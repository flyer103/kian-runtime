# ADR-090 — Config, inline and Router-authored plans share one admission primitive

- Status: accepted (2026-11-29, operator gate approved)
- Related: [ADR-052](ADR-052-job-model.md) (job model), [ADR-060](ADR-060-off-peak-deferral.md)
  (durable admission rows), [ADR-086](ADR-086-structured-output-validation.md) (plan validation)

## Context

Today a run plan comes from the declared job catalog and the CLI admits the same frozen plan that a
trigger would use. Inline and Router-authored plans need a plan from a different source, but they
must not acquire a weaker validation path, different defaults, a different digest, another run
identity derivation or a second inbox writer. A separate planner-only admission path would make
“same job id, different rules” possible and would let an agent bypass a config refusal by choosing
the tool surface.

The durable unit is still the first input row and its committed `job` marker. Plan bytes must be
fixed before that row is admitted; a file, live config entry or Router turn cannot be consulted
again after admission.

## Decision

1. **One bundle-level admission primitive accepts every plan source.** The primitive takes a
   candidate plan value, the requested job id, slot, trigger kind, server-minted provenance, optional
   verified self-dev facts and the store handles. It performs shape decoding, default filling,
   plan validation, secret scanning, canonicalization, digesting, run/session/key derivation,
   identity-conflict checking, first-input row construction, inbox admission and advisory wake.
   Config, CLI inline and Router `run_job` call this primitive; none writes an input row itself.

2. **The validation sequence is identical and refusal precedes every side effect.** The order is:
   closed decode of `{id, limits, steps}` with unknown fields refused; fill the same `JobLimits`,
   `StepPlan`, `produces`, `verify`, effect and failure defaults; run every implemented plan rule
   (V1–V38, with V30 refusing a policy whose phase this build does not implement), including the
   ADR-086 8 KiB schema bound; run the existing secret-shaped-literal scan over prompts
   and schemas; compute `canonical_json(resolved_plan)` and `plan_digest`; derive
   `run_id = job@slot`, the run session and `kian:job:run:<run_id>`; compare any existing stream or
   inbox marker; then admit one row. A refusal writes no row, emits no event, sends no wake and
   creates no child.

3. **The CLI inline form is `kian job run <job-id> --plan FILE`.** `FILE` is one YAML document
   containing a `JobPlan` object (`id`, optional `limits`, `steps`); JSON is accepted because it is
   a YAML subset. Multiple YAML documents, unknown fields, unreadable files and over-limit plans are
   refused. `plan.id` must equal `<job-id>` byte-for-byte after YAML decoding. File parsing is done
   once; the file is never consulted after admission. A fresh `manual:<ULID>` slot remains the
   default, and `--slot` remains the explicit idempotency choice.

4. **Inline plans are manual-only and cannot declare triggers or alerts.** Their top-level key set
   is exactly `{id, limits, steps}`. A `triggers`, `alerts`, `plan_source`, `plan_author`,
   `plan_digest` or `job` key is refused explicitly; it is not ignored as unknown metadata. Inline
   admission never creates, edits or arms a scheduler entry. A declared config job may be run with
   an inline plan of the same id; the plan is frozen on the new run and existing config declarations
   are not mutated.

5. **Router admission is the `run_job` bundle tool.** Its arguments are
   `{"job":"<job-id>","plan":<JobPlan object>}`. `plan.id` must equal `job`. The tool has no slot
   argument. It reads the committed `tool/call` that invoked it and derives
   `slot = "router:<uuid5(router-session, \"kian:router-run:\" + call.id)>"`, so a replay of the
   committed call derives one run and a distinct call id intentionally derives a new run. The tool
   records trigger `manual`, only admits the row and wakes; it never drives, places or settles that
   run. It is mounted only on the assembled Router session selected by the deployment profile and
   refuses any other session. The nested `plan` accepts only the same `{id, limits, steps}` shape as
   an inline file, so a Router plan cannot declare triggers or alerts either.

6. **Provenance is server-minted.** A config-resolved plan carries `plan_source:"config"` and
   `plan_author:"operator"`. A CLI inline plan carries `plan_source:"inline"` and
   `plan_author:"operator"`, regardless of file contents. A Router plan carries
   `plan_source:"router"` and `plan_author:"<Router session id>"`, where the value is the full UUID
   of the session whose committed `tool/call` is being served. A caller cannot provide either
   provenance field; the Router's model-authored arguments do not authorize themselves.

7. **The first input is the freeze point.** The admitted row contains the exact `job` marker
   produced by the shared primitive: resolved plan, defaults, canonical digest, provenance and
   optional self-dev evidence. When the row becomes `input/admitted`, those bytes are authority for
   every later tick, replay and continuation. Editing the inline file, config or Router context
   afterwards changes no live run. A second job-marked input is invalid input.

8. **Identity conflicts are identical across sources.** Before admission the primitive checks both
   committed events and the durable inbox for the derived run session. The same marker means a
   duplicate admission and reports `deduplicated:true`; a different plan, provenance, job id, slot,
   trigger or self-dev payload means `run_identity_conflict` and writes nothing. A digest mismatch
   or malformed existing marker is refused rather than overwritten.

9. **Admission is idempotent, wake is advisory.** Repeating the same `(job, slot, plan bytes,
   provenance)` returns the existing row. Concurrent callers race on the existing inbox key; one
   row wins. The wake happens only after the row is durable and may fold or be lost; startup inbox
   rebuild discovers the row. A crash after admission and before wake therefore loses no work.

10. **No new event kind or route.** Config and inline runs use the existing `input/admitted.job`
    marker. Router runs additionally leave the pre-existing `tool/call` on the Router stream that
    names the plan and fixes the slot derivation. The Router tool schema is additive for newly
    assembled Router sessions; existing sessions retain their persisted prompt and tool bytes.

## Consequences

- A plan cannot become more permissive by entering through an inline file or Router tool.
- Config, inline and Router runs share plan digest, defaulting, identity, refusal and dedupe
  behavior.
- A Router call and an inline operator command are auditable at their own sources and freeze the
  same kind of run marker.
- Inline plans are useful for manual experimentation and Router plans for authored work, without
  creating a second scheduler, trigger system or alert system.

## Rejected alternatives

- **Let the CLI and Router construct markers directly.** They would duplicate admission and drift.
- **Accept a file or Router value and re-read it after wake.** The run could execute bytes that
  differ from the digest or first input.
- **Let inline plans declare triggers or alerts.** A one-off plan would acquire durable scheduling
  authority outside the config catalog.
- **Use a caller-supplied Router slot.** It would let the model choose run identity and defeat
  call-replay idempotency.
- **Require every inline job id to exist in config.** Config is an inventory, not the admission
  authority; the frozen plan and identity check are sufficient for manual runs.
- **Trust plan-provided provenance.** A model or file could claim to be the operator.

## Limits and unverified items

- Inline and Router runs may use the same job id as a config declaration but never modify that
  declaration. Existing alerts keyed by that job id retain their current config lookup semantics;
  this ADR does not introduce source-scoped alert routing.
- The shared admission primitive, the V35 shape checks, the Router `run_job` tool schema, the
  inline `--plan` path and L2 admission/replay/conflict tests are landed. Exact YAML duplicate-key
  behavior, a live Router wrapper turn and crash tests at every admission window remain unverified.
- The Router UUID derivation prevents a keyed-in argument from choosing identity; it does not make
  two intentional calls with different ids the same run.
- Configuration mutation, Router-scheduled or event-triggered plans, approval workflows, parallel
  steps and cross-run dependencies are outside this admission surface.
