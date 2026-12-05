# ADR-131 — Capability-aware placement preference

- **Status**: accepted (owner direction, 2026-12-05)
- **Date**: 2026-12-05
- **Supersedes**: none
- **Related**: [ADR-032](ADR-032-worker-declared-capabilities.md) (worker-declared capabilities),
  [ADR-125](ADR-125-worker-delegated-local-agents.md) (declared agent adapters),
  [JOB-MODEL](../JOB-MODEL.md) §9, [WORKER-MODEL](../WORKER-MODEL.md) §5/§9
- **Deciders**: owner

## Context

Placement already filters a step's `requires` as a hard constraint and then sorts the surviving
candidates by `(state_rank, tried_rank, declared_rank, id)` ([JOB-MODEL](../JOB-MODEL.md) §9.3).
The only way to say "run this step on the machine that has a GPU, or on the one that declares
`codex`" is therefore `prefer` with a list of **worker ids**.

Ids are the least stable axis a fleet has. They change when a laptop is renamed, when a VPS is
replaced, when a second machine joins. A plan written against ids is either pinned to a machine
(and then fails on a fresh fleet) or forced to enumerate every id it might ever see (and then ranks
nothing on the fleet that actually exists). Capabilities are the axis the worker already declares at
registration ([ADR-032](ADR-032-worker-declared-capabilities.md)), are already sanitized and bounded, and are
already cached durably for a catalog read.

## Decision

`prefer_capabilities` becomes the soft counterpart of `requires`: a step (and, as a job-wide
default, the job's `limits`) may declare an **ordered** list of capability names that describe the
worker it would rather run on — never a filter.

**D1 — Surface.** New optional `prefer_capabilities: string[]` on a step, plus the same field on
`limits` as the job-wide default. A step's own list wins outright, exactly like `prefer` (a step
list is not merged with the job's). Distinct from `requires`: `requires` is a hard filter, a
`prefer_capabilities` entry never removes a candidate. Entries follow the capability vocabulary (at
most 16, unique within one list, each 1..=64 bytes, lowercase `[a-z0-9._-]`).

**D2 — Order.** The sort key becomes

~~~text
sort key := ( state_rank, tried_rank, declared_rank, capability_rank, id )
capability_rank := earliest index in the effective prefer_capabilities list whose name the
                   candidate declares, else usize::MAX
~~~

`declared_rank` (the explicit worker-id `prefer` list) still outranks `capability_rank`: naming a
machine remains a stronger statement than describing one. Id order still breaks the tie, so placement
stays total, deterministic and diffable.

**D3 — Soft by construction.** No new refusal code, no new deferral, no admission change. A
capability that no live worker declares ranks nothing and never fails a load; a stale declaration can
only mis-rank, never admit a worker that `requires` excluded, and never grant authority — placement
remains eligibility, not authority (§9.2, WORKER-MODEL §9).

**D4 — No protocol, no migration, no core change.** The declaration already arrives in `register`
and is already cached in `endpoint_registry.capabilities`; this ADR adds a plan-side reader and one
sort key component. The frozen-plan form omits the key at its empty default, so every
`plan_digest` written before this change stays byte-identical.

## Adversarial review

| Failure / boundary | Answer |
|---|---|
| Crash between evaluation and dispatch | Nothing new is persisted: the key is read from the frozen plan and the catalog, and the committed dispatch record already freezes the choice (§8.3, J3). |
| Plan authored against a capability no worker declares | Ranks nothing; the step places exactly as it would without the list. A plan that *needs* the capability must say `requires`, whose refusal (`no_capable_worker`) is unchanged. |
| Typo in a capability name | Silently inert, like an unrecognized `prefer` id. Deliberate: a soft hint must not fail a load, and `requires` is the loud axis. |
| Duplicate entries / over-long names | Refused at load (V39), so the digest of a loaded plan cannot encode an ambiguous preference. |
| Stale declaration (worker offline, cache says `gpu`) | It may rank first and then fail its own timeout — the same honest failure an id-`prefer` would produce. Preference never becomes verification. |
| Two workers declare the same preferred capability | Tie falls through to `id`, so placement is stable across processes. |
| Historical plans | Omitted at empty, so old digests recompute to the same bytes. Non-empty lists are new plans only. |
| Prompt-prefix cache | No tool schema, no prompt byte changes: this is plan/placement data, invisible to the model. |

## Alternatives considered

- **Reuse `prefer` with a `cap:` prefix.** Rejected: overloading a string list makes validation,
  precedence and the sort key ambiguous, and the "unrecognized id ranks nothing" rule would silently
  swallow a malformed prefix.
- **Score by number of declared capabilities.** Rejected: `requires` already demands the whole
  required set, so "more capabilities" is not "more suitable", and it would make placement depend on
  unrelated declarations.
- **Weights for load, cost, region.** Rejected for this slice: no source of truth exists for cost or
  region, and load is already handled by the busy exclusion plus the defer budget. Adding weights
  without a truthful input would make placement look smarter than its evidence.
- **Route agent runs across workers by capability.** Rejected here: it breaks one-worker binding and
  needs its own ADR (WORKER-MODEL §9).

## Consequences

- A plan expresses "prefer the GPU box" or "prefer a worker that declares `codex`" without naming
  ids, so the same plan stays meaningful across a fleet change.
- Placement gains one sort component; the candidate list already recorded in the stream makes a
  surprising choice explainable (§9.2 rationale).
- The frozen-plan schema grows one optional key; old digests are untouched.
- No operational surface changes: refusal codes, defer budget, admission and the catalog are as they
  were.

## Non-goals

- Hard capability requirements beyond `requires` (no "at least k of n").
- Any authority, sandbox or tool-grant effect.
- Cross-worker routing of `agent_run`/exec tool calls.
- Cost/region/load scoring.

## Slices

- **S1** — plan schema + validation (V39) + frozen-form compatibility, with L1 tests including a
  historical-digest check.
- **S2** — `Candidate::capability_rank` and the §9.3 sort key, with L1 ordering/refusal tests.
- **S3** — docs: JOB-MODEL §7.1/§8.1/§9.3 + V39 row, this ADR, DESIGN pointer if it names the key.
