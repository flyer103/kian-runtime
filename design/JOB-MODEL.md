# Kian — Job Model (normative)

> **Status: normative.** Date: 2026-11-28.
>
> This document is the contract for declarative, multi-step work. It defines what a **job** is,
> how a **run** is carried, how a step's **placement** is chosen, how an **artifact** is handed
> between steps, and how a step or a run is **proven** done.
>
> It does not define the event envelope, the trigger clock, worker membership or its wire protocol,
> channel adapters, or serving transports. It relies on those contracts only through the facts it
> names: an append-only session stream, an admitted input row, a child session, a channel receipt,
> and a read-only worker catalog. Where this document names such a fact it means the fact, not a
> particular implementation.
>
> This contract adds **no** new event kind, **no** new authoritative table and **no** new crate. Its
> additive plan fields, event keys and serving surfaces are introduced in the owning contract
> sections; wire shapes are fixed by [API-CONTRACT](API-CONTRACT.md). The durable source remains the
> run stream, its child streams and the durable inbox.

## 0. Scope and reading

The failure this contract prevents is a *category* failure, not a bug. An operator asks for
"at 09:00 fetch, then summarize, then send, and tell me the truth about whether it was sent", and
the runtime answers with four unrelated mechanisms: a scheduler, a spawn path, a channel adapter
and an evidence gate. Each owns a different third of the answer. Gluing them into one prompt works
once and then rots: the prompt encodes placement, an exit code stands in for delivery, and nothing
can answer *which step failed* or *did the message land*.

| Question | Answered here |
|---|---|
| What work is it, as a composition of steps? | §7 |
| When does a run start, and what does a missed slot mean? | §2.1, §7.6 (the trigger clock itself is external) |
| Where does a step run, and which worker provides its hands? | §9 |
| How is a step's attempt carried and fenced? | §5, §6, §8 |
| What proves the step happened? | §11 |
| What does a run's status mean? | §11.4, §15 (a projection, never a row) |
| What happens when the conductor dies? | §16 |

A request reaches the runtime through one of three entries, and only one of them involves a plan:

| Entry | Needs a frozen job plan? | What it creates |
|---|---|---|
| ordinary session (chat, agent, harness) | no | a session driven by its own loop |
| job run | yes | a session whose first input carries a job marker and whose driver is the conductor |
| control or observation | no | an input row, a CLI read, or a Router client call against an existing run |

"Router is optional" therefore does not mean "every request is a job": it means the job path is one
entry among several, and a deployment may run jobs with no Router at all. The plan is an internal run
fact produced at admission. A configured trigger resolves declared plan bytes; an operator may admit
an inline plan, and the Router may author one, but every source passes the same admission primitive
and freezes the same kind of marker.

The four axes are trigger, plan, placement and evidence. They may influence each other only through
the five named functions in §2.5. Everything else in this document is either a consequence of that
isolation or a rule that keeps the event stream the only truth.

## 1. The pattern

### 1.1 The concrete need

The driving case is one operator's daily digest: at 09:00 Asia/Shanghai fetch model rankings,
Hacker News and Hugging Face; summarize in Chinese; send one iMessage; report whether it *really*
left the building; alert if it did not. Today it is a launchd plist running a shell script on a
Mac, which SSHes to a VPS, which calls a model over HTTP, which shells back out to a local binary
and then polls a chat database twelve times hoping for a sent flag. Each hop is a separate failure
domain, none of them reports, and the success signal is a side effect of the delivery tool rather
than a receipt.

Read past the deployment accident and the requirement is not "cron" and not "a workflow engine".
It is one sentence:

> A named composition of steps, each of which declares the capabilities it needs and the evidence
> that proves it happened, started by a trigger, carried to completion by the runtime, and never
> silently declared successful.

That sentence is general. It recurs in every shape of "do these things in order on the machines that
can, and tell me the truth": nightly reports, ingestion pipelines, release checks, multi-machine
sweeps, agent-authored plans. The alternative — a big prompt plus shell chaining — is not a smaller
design, it is the absence of one: placement, retry and verification end up encoded in prose, and
the runtime cannot report on work it cannot name.

### 1.2 What one config object conflates

A single config object folds four independent decisions into one shape. A schedule that carries
steps, prompts, placement hints and a delivery poll in one struct fuses them, which is what forces
questions such as "does max_concurrent mean per task or per step?" Separating the axes answers most
of them by construction.

| Ask | Axis | Gap this contract fills |
|---|---|---|
| Fire at 09:00 Asia/Shanghai, catch up the latest missed slot | trigger | a schedule can name a session or a channel topic, but not a composition of steps |
| Never hardcode a hostname in the work | placement | capabilities exist as a declaration; nothing selects on them |
| "local first, VPS as fallback, never the wrong machine" | placement | no rank, no candidate set, no refusal path |
| fetch → summarize → send, with data dependencies | plan | a firing is one turn; there is no step |
| 256 KiB artifact cap, by reference, no truncation | plan | no artifact notion at all |
| success = a fresh sent row with no error | evidence | the adapter proves it; nothing declares it as the step's proof |
| alert within minutes when both paths fail | evidence + trigger | no failure hook independent of the step that failed |
| per-step status, attempts, latency | evidence | events exist, unfiltered; no run index, no CLI |
| retries and timeouts per step | plan | no per-step budget, no run budget |

### 1.3 The composition rule

The abstraction is worth having only if future needs extend it by adding a **value**, never a new
**mechanism**:

> Every new requirement must be expressible as a new value in exactly one of four vocabularies — a
> trigger kind (§2.1), a step action (§7.3), a capability (§9.2), or a check (§11.2) — and must not
> require a second scheduler, a second spawn path, a second delivery path, or a durable status
> column.

That rule is the acceptance test for this document. It is why the event surface adds keys rather
than kinds: every fact the model needs is already a fact the event catalog records about a session.

## 2. The four axes

### 2.1 Trigger — *when*

A trigger is an occurrence with a durable **slot** token, unique within a job. The slot makes a run
idempotent: (job, slot) names at most one run, forever.

| Kind | Slot token | Notes |
|---|---|---|
| cron | the firing id schedule_id@fire_time | one slot per scheduled instant; catch-up and overlap are trigger policy |
| manual | manual:<26-character ULID> | one slot per operator request; an explicit slot may be supplied for idempotence |
| alert | alert:<failed run id> | at most one alert run per failed run with an enabled alert declaration; a run without a committed failed verdict does not alert |
| parent | parent:<trigger id>:<occurrence id> | a committed source-run verdict is the occurrence; the source run and verdict seq are part of identity |
| event | event:<trigger id>:<occurrence id> | a channel occurrence or committed source-session event is the occurrence |

Configured `kind` is one of `cron`, `parent` or `event`; `alert` remains synthetic-only. A parent
trigger names one source `job` and a non-empty, duplicate-free subset of run outcomes
`succeeded|unverified|failed|cancelled`. It observes the committed run verdict, never a
`session/ended` and never a step verdict. An event trigger selects exactly one source:

* `channel` names a declared channel and uses the existing subscription matcher vocabulary:
  `always`, `{mentions:<string>}` or `{topic:<string>}`. The adapter's non-empty `event_id` is the
  channel occurrence; an empty id admits nothing.
* `session` names one exact session UUID and a non-empty, duplicate-free set of existing durable
  event kinds. It advances a durable per-trigger cursor only after the bounded committed batch has
  been evaluated; read errors and inbox errors leave the cursor unchanged. A cursor ahead of the
  source head is `cursor_ahead` and admits nothing until an operator resolves the inconsistency. An
  unknown or empty source session waits. A permanently refused matching event advances only after
  its refusal is audited, so it cannot block later events.

A parent or event trigger refuses every cron-only field. Every trigger id is unique across schedules
and jobs; `enabled:false` is validated and listed but observes nothing. A trigger added after a run
settled does not backfill it: its parent watermark starts at the source job's current settled head.
Occurrence observation is at least once, while admission identity is at most once. A trigger-created
marker carries the source occurrence's `trigger_ref.ancestry`; before admission the coordinator
refuses `event_trigger_cycle` when the target job equals any ancestor job. Parent jobs cannot name
themselves, use the reserved `alert.` prefix, or form a declared parent-job cycle. A channel or
session payload is referenced by identity and is not copied into the plan or model prompt merely
because a trigger matched.

A trigger resolves a slot into a run **decision**: which job, and which plan bytes. Resolution is a
pure function of the admission request, committed source occurrence and loaded declarations, and
happens before admission. A configured job resolves its declared plan; a template is a declared plan
with no trigger and resolves through the same config path. Inline and Router-authored plans are
validated, digested and frozen by the same admission rule. The trigger never executes; it freezes
the plan and admits one input row with a slot token. A source contributes at most one bounded batch
per pass; parent verdicts, channel events and session tails are evaluated in that order, which is an
admission order rather than a run priority ([ADR-094](decisions/ADR-094-event-and-parent-triggers.md)).

The cron trigger has one clock, one cursor and one firing record. It supports catch_up = skip or
latest and overlap = skip, and nothing else in v1. A missed slot with catch_up = latest produces at
most one run, for the latest missed instant; catch_up = skip produces none. overlap = skip means a
firing is skipped while a run of the same job is still live. There is no catch_up = all in v1.
The cursor is claimed insert-first-wins on (schedule_id, fire_time), so a double tick, a restart and
a catch-up pass converge on one run.

### 2.2 Plan — *what*

A plan is a named, ordered-by-dependency set of steps. It is **declaration only**: no worker id, no
hostname, no absolute path, no time of day, no secret. Its whole authority is §7.

### 2.3 Placement — *where*

Placement is a pure function of the step's declared capabilities, the read-only worker catalog, the
declared rank, and the catalog's live binding hint. It is computed **once per attempt, before the
attempt exists**, and committed in the attempt's dispatch record. It is never recomputed: J3.

A deliver step is not placed. It runs in the conductor's own drain and has no worker binding.

### 2.4 Evidence — *did it happen*

A step declares checks; the checks are predicates over the committed events of the attempt. A step
whose checks do not pass is not successful, no matter what its process exit code or its model
output said (J7). The run's outcome is a fold over step outcomes (§11.4).

### 2.5 Isolation rule

The axes may influence each other **only** through these named functions:

| From → To | Function | Section |
|---|---|---|
| trigger → plan | resolve(job_id) + canonicalization + digest | §7.4 |
| plan → placement | candidates(step, catalog) | §9.2 |
| plan → evidence | checks(step.verify) | §11.2 |
| attempt → evidence | observed(attempt events) | §11.3 |
| evidence → trigger | alert(run, reason) = a new run of an alert job | §13.6 |
| committed run verdict → trigger | parent_occurrence(run verdict) = one source-discriminated trigger occurrence | §2.1 |
| exact plan reference → readiness | run_dependency(ref) = satisfied, pending, failed, or unreadable | §8.1 |

No other cross-axis channel exists. A plan may not contain a placement decision beyond the checked
pin of §9.2, a trigger may not contain plan content beyond the job id, a placement may not weaken a
check, and a verdict may not start a step.

## 3. Terminology

Every term below is either an existing runtime noun or a noun this document owns. No term is a
table, a daemon, or a service.

| Term | Kind | Definition |
|---|---|---|
| **job** | config declaration | A named, reusable plan plus its limits. It carries no trigger and no state. |
| **plan** | config, frozen per run | The ordered DAG of steps plus limits. Canonicalized to bytes and digested. Once a run is admitted, that copy is the plan. |
| **step** | plan node | id, action, depends_on, requires, inputs, produces, timeout_ms, retries, effect, pin. A description, never an execution. |
| **trigger** | existing runtime fact | What makes a run exist: a cron slot, a manual command, an alert, a parent verdict, or a channel/session event. Its only job is to resolve an occurrence and admit one input row with a slot token. |
| **slot** | derived string | The discriminator that makes (job, slot) unique: a fire time, manual:<ULID>, alert:<failed run id>, or a deterministic parent/event occurrence slot. |
| **run** | session | One execution of one job at one slot. A run is an ordinary session whose first input carries a job marker; its drain is driven by the conductor. There is no run table. |
| **run id** | derived string | job_id@slot. |
| **conductor** | loop driver decorator | The driver that runs a run session's drain. Stateless: every tick re-derives run state from committed events. |
| **attempt** | derived pair | (step, attempt_no), attempt_no starting at 1. A retry is a new attempt, never a re-run of the same one. |
| **dispatch record** | parent-side commit | The run stream's thread/started for one agent attempt, carrying the frozen placement and exec_worker. Written before the child is admitted, so a crash after it is a re-drive, not a lost spawn. |
| **placement** | derived once per attempt | The resolved execution site for an agent step: a worker id. Deliver steps have no placement. Computed from requires × the catalog × declared priority, then committed. |
| **artifact** | reference | One declared output of an attempt: name, media, bytes, sha256, ref, producer. A text ref points at committed event bytes; a binary ref points at a disposable content-addressed blob. The event stream remains the store of record for identity and lineage. |
| **effect** | plan attribute | read (retry freely) or write (a side effect that may have happened). Drives the retry gate (§10). |
| **verdict** | event | An evidence/verdict on the run stream: gate, passed, checks, attempt, plus the additive job key. |
| **step outcome** | derived enum | succeeded, unverified, invalid_output, timed_out, interrupted, needs_operator, failed. A skipped step has no attempt outcome; skipped is a step state. |
| **run outcome** | derived enum | succeeded, unverified, failed, cancelled. These are the only settled outcomes. |
| **park** | execution state | The conductor holding its drain while a run is unfinished: it yields TurnDone on a coarse tick and writes nothing. There is no "waiting session state". |
| **job marker** | additive input key | The object on the first admitted input row that carries run_id, job_id, slot, trigger, plan_source, plan_author, plan_digest and plan. It is authority; the human-readable content is not. |
| **run verdict** | event | The single evidence/verdict with gate run that records the settled run outcome. It is the only outcome record; session/ended never carries a job key. |
| **driver** | loop driver | The single loop that advances a session, selected when the session is assembled and fixed for its life. For a job run it is the conductor; for any other session it is the ordinary loop, the Router driver, a worker loop, or a harness. |
| **Router** | optional bundle session | An ordinary session that may act as front door, client, plan author and observer. It is never the driver of a job run and never a layer inside one. |
| **plan_source** | additive input field | Audit provenance of the frozen plan: config, inline, or router. It never overrides the plan bytes or the digest. |
| **plan_author** | additive input field | Audit provenance of the author: operator, or the full Router session UUID for a router plan. It is never an external planner id. |

Two naming rules, stated so the vocabulary does not drift:

1. **No new noun for "task".** A step is not a task. A step's child may itself use the ordinary
   delegation surface, and that has nothing to do with plans.
2. **No new noun for "workflow".** A plan is a *data* description of who runs what next, executed by
   a drain that may be re-driven from bytes. It is not a program and it is not re-executed as a
   deterministic workflow.

Publishing is not a job action. A step that publishes is an agent step whose prompt asks it to use
the publish tool; the tool's own contract owns the sequence and its receipt, and the step declares
publish_ok as its evidence (V33). The job model owns only agent and deliver steps. The tool is
implemented ([ADR-085](decisions/ADR-085-the-publish-tool.md)); the retired conductor publish
action is kept only to replay plans frozen before it was retired ([ADR-084](decisions/ADR-084-publishing-is-a-tool-not-a-job-action.md)).

## 4. Invariants

These are the whole contract. A later change that violates one is a new design, not an edit.

**J1 — The stream is the sole truth for a run.** Every run fact is an event on the run session, or
on a child session reachable through thread/started. There is no run row, no board, no job status
column, no scheduler database. Status is a projection. Consequence: deleting the status projection
loses nothing.

**J2 — The plan is frozen at admit.** The run's first job-marked input carries the canonicalized
plan and its digest. The conductor executes that plan, byte for byte. A config edit after admit
never affects a live run; a re-drive re-reads the committed copy. The frozen digest is on the
stream, so "explain this run" does not trust the config file.

**J3 — Placement is computed once per attempt and committed before the child exists.** The dispatch
record carries exec_worker and the candidate list with the reason the winner won. A re-drive reuses
the committed choice and never re-runs selection. A retry is a new attempt with a new selection.
Deliver steps are not placed.

**J4 — Dispatch is idempotent by derivation.** (run, step, attempt) derives the child's thread id,
session id and task id by uuid5 (§6). The dispatch record is written by the parent before the child
input is admitted; the child input's idempotency key is derived too. A crash anywhere in the
sequence heals by re-deriving the same ids and re-admitting under the same key — never a second
child, never a second inbox row.

**J5 — The conductor is the only spawner of its run's steps.** No scheduler, no CLI, no HTTP
handler, no operator command ever spawns a step. The control plane only admits the run input row.
An operator cancel admits a control row; it does not write execution.

**J6 — A conductor never settles while the run is unfinished.** It parks (§5.4). It must never yield
Settled with an unfinished plan, because Settled plus an empty inbox ends the session completed and
a terminal end freezes the stream — the run would be permanently un-drivable. It ends the run
exactly once, through one session/ended.

**J7 — No evidence, no success.** An attempt is succeeded only with a passing evidence/verdict whose
checks the plan declared. A child's completed end, a zero exit status, and a report that merely
claims success are never success by themselves. An attempt that ends without evaluable evidence is
unverified, a first-class non-success. Unverified is permitted only where the plan explicitly
accepts it (§8.1).

**J8 — A retry is a new attempt, never a re-drive of the old one.** New identity, new child, new
placement. A step never rebinds a worker, never waits for a worker to come back, and never re-sends
a request whose effect is unknown (§10).

**J9 — The effect gate is decided before the retry, not after it fails.** effect: read may be
retried freely. effect: write may be retried only when the plan declares idempotent: true or the
previous attempt provably did not reach the effect. Otherwise the attempt is needs_operator and the
run halts honestly instead of guessing.

**J10 — Artifacts are references, not copies.** A text artifact is producer session, seq, bytes and
sha256 pointing into committed, immutable event bytes: no TTL, no storage, replayable forever. A
binary artifact is producer identity, media type, byte count, sha256 and an event-carried blob
reference. The blob is a disposable content-addressed cache with no per-blob TTL; the global
artifact GC owns retention. A missing or unreadable blob is `artifact_unavailable` (the check fails),
never empty bytes or success. An artifact over its declared cap is a failed attempt, never a
truncation ([ADR-092](decisions/ADR-092-binary-artifacts.md)).

**J11 — One clock per stage, enforced by the parent.** timeout_ms bounds exactly one attempt and
deadline_ms bounds exactly one run. At timeout or deadline, the parent conductor alone commits the
attempt verdict, then admits its terminal child-cancel intent, then retries or settles. Neither
clock bounds admission, dispatch or queue pickup: "no candidate" is an instant refusal, and a busy
worker wait is bounded by defer_budget_ms.

**J12 — Truth is monotone.** The first committed step verdict for an attempt, and the first
committed run verdict for a run, are final. Facts that arrive later from an abandoned child are
recorded on that child's stream and are never folded back into the run's outcome. Why: an abandoned
child may still finish; the run must not oscillate. A later verdict with the same (gate, attempt)
key is ignored and does not rewrite the first; a verdict for a later attempt is a retry's own fact.

**J13 — Job facts are non-context-bearing.** No placement candidate, verdict, check result, artifact
ref, digest, or slot token is rendered into a model prompt or into the cacheable prefix of a later
turn. The only model-visible job content is the child's task message, built deterministically from
the frozen step: identity (run session id, step, attempt), the prompt verbatim, and inlined text
inputs. The identity is the uuid, never the slot-bearing run id. Plan bytes, step digests, candidate
lists and verdicts stay on the run stream.

**J14 — A delivery is a receipt, not a return value.** A deliver step succeeds only when a
channel/delivered receipt for the frozen target and this attempt's call id exists and no failure
fact for the same call id follows it. A transport ok without a receipt, and a receipt for a
different target or a different call id, are both failures. Multi-part sends produce one logical
receipt; partial delivery is not success unless the plan explicitly accepts it.

**J15 — Capability is eligibility, never authority.** requires narrows which workers may run a step.
It grants nothing and enforces nothing: execution authority is the worker's own tool grants and
sandbox. A plan that needs a privileged effect must select a worker that already has it; the
selector cannot confer it, and a worker that lacks the tool fails the step honestly.

**J16 — No silent degradation.** Every refusal is an in-stream fact with a reason code: no
candidate, cap exceeded, digest mismatch, gate failed, allowlist miss, budget exhausted, identity
conflict. Nothing runs anyway, nothing is dropped without a record, and an unreadable child stream
is unknown — never "still running", never "dead".

**J17 — Cancellation is a terminal close.** The parent conductor settles every outstanding attempt,
admits each child's durable terminal-cancel intent, and only then writes exactly one cancelled run
verdict followed by the engine's one atomic session/ended{cancelled}. A read attempt, or a write
with no effect fact, settles interrupted with a cancelled check; a write with a committed tool/call,
receipt or other observable effect settles needs_operator. The child's own drain consumes the intent
and ends cancelled; the parent never writes the child stream. Cancel is idempotent by input key; a
cancel that arrives after the run verdict is a no-op.

**J18 — The run verdict is the sole outcome record.** session/ended carries no job key. Status,
settlement and alerting read the run verdict first. A terminal end without a run verdict is failed
with reason ended_without_outcome; it is never inferred as success from the end reason.

**J19 — One run, one driver.** Exactly one driver advances a session. For a job run that driver is
the conductor, selected by the job marker on the stream; for any other session it is the loop the
deployment's profile and the session's committed facts select. The choice never changes during the
session, no two drivers share a stream, and a run is never handed from one driver to another.

**J20 — The Router is a client, never a co-driver.** A Router session may route intent, submit and
observe a run, cancel it, and author a candidate plan before admission. It may not drive a run,
write or settle a verdict, mutate a frozen plan, bind a worker, or bypass spawn admission. The
conductor never calls the Router to decide a step; a step that needs model judgment is an agent step.

## 5. The run: carrier, conductor, park, end

### 5.1 A run is a session

The three candidate carriers and why only the third survives:

| Carrier | Verdict |
|---|---|
| A durable job_runs table with a status column | **Refused.** A second store of authority; status must be a projection. |
| A supervisor daemon that spawns children on a timer | **Refused.** The control plane would be writing execution and a global dispatcher would exist. |
| **An ordinary session whose driver is a conductor** | **Chosen.** The only legal orchestrator is a drain. A trigger already admits an input row into an ordinary session. |

A run session is not special in any persistent way: no new state machine, no new event kind, no new
table. What is special is only which driver claims its drain and what that driver does.

### 5.2 The first input row carries the plan

The trigger admits one row:

~~~json
{
  "role": "user",
  "content": "Run job \"digest\" for slot 2026-11-23T09:00:00+08:00 (cron).",
  "job": {
    "run_id": "digest@2026-11-23T09:00:00+08:00",
    "job_id": "digest",
    "slot": "2026-11-23T09:00:00+08:00",
    "trigger": "cron",
    "plan_source": "config",
    "plan_author": "operator",
    "plan_digest": "sha256:9f2c...",
    "plan": { "steps": [ ... ], "limits": { ... } }
  }
}
~~~

Rules, in order of authority:

1. job is an additive key. The conductor reads it from the event bytes; it never parses the human
   content to recover the plan, the slot or the job id.
2. The content line is for humans, operators and the read model. It is never authority.
3. The row's idempotency key is run_input_key. A duplicate fire for the same (job, slot) is the
   same row, so a restart, a double tick and a catch-up converge on one run. An alert is the one
   exception: it uses alert_input_key, because its identity is derived from the failed run, not
   from a new trigger fire.
4. A row whose job key is present but unparsable (unknown schema version, missing plan, digest
   mismatch against the canonicalized plan) makes the conductor end the run failed with reason
   invalid_job_input. It does not fall back to "run as a plain agent": an unverified plan must not
   execute with the wrong authority.
5. A session whose stream has no job marker is never claimed by the conductor, even if the session
   id matches a derived run id. Routing is derived from the stream, not from a registry.
6. The first job-marked input is the run's plan. A second job-marked input on the same run is
   invalid_job_input; a plan is never mutated by a later steer.
7. The derived run session id must not already belong to a session without the same job marker. If
   it does, the trigger refuses to admit with run_identity_conflict; it never overwrites or reuses
   another session's stream.
8. plan_source is config, inline or router; plan_author is operator, or the full Router session UUID
   for a router plan. Both are server-minted audit provenance, never authority: the plan bytes and
   the digest remain the only execution input. Config plans pair source `config` with author
   `operator`; inline plans pair source `inline` with author `operator`; Router plans pair source
   `router` with the Router session id. A caller-provided provenance field is refused.
9. A session without a job marker is not a run and carries no plan. A request that does not choose the
   job path does not need one; a job run always does, but the plan may be resolved from a declaration
   and need not be written by the caller.
10. Config, inline and Router plans use one admission primitive. It performs closed decoding, default
    filling, validation V1–V39, secret scanning, canonicalization, digesting, identity derivation,
    conflict checking, row construction, inbox admission and advisory wake. A refusal precedes every
    side effect. Repeating the same `(job, slot, plan bytes, provenance)` deduplicates; a different
    frozen identity is `run_identity_conflict` ([ADR-090](decisions/ADR-090-inline-and-router-authored-plan-admission.md)).

The frozen plan is stored in the event, not in the content, for three reasons: events are the
immutable record; the digest can be recomputed by any reader; and the plan cannot be confused with
prompt text by a model.

### 5.3 The conductor

~~~text
serve driver
  ├─ Router session                  → RouterDriver
  ├─ thread lineage                  → WorkerLoopDriver
  ├─ job marker on first input       → JobLoopDriver(inner = the ordinary agent loop)
  └─ else                            → default agent loop
~~~

The branches are disjoint, and the job marker is authoritative: a stream whose first input carries a
job marker is a run and is driven only by the conductor. A Router session, a thread child and a
plain session are never claimed by the conductor, and a child's driver is its own loop, not its
parent's. The conductor is a decorator over a real loop driver. It is not a new engine and not a new crate of
execution logic. Its own turn is not a model call. Its state machine per tick:

~~~text
tick(now):
  promote_inputs()                            # drain newly admitted rows first (cancel, notes, answers)
  facts = derive(run_stream)                  # pure: plan, dispatch records, verdicts, outcomes
  if facts.run_verdict: ensure_end(facts); return finished
  if canceled(facts): settle_outstanding(cancelled); ensure_child_cancel_intents(); write_run_verdict(cancelled); end(Cancelled); return finished
  if invalid_input(facts): write_run_verdict(failed, invalid_job_input); end(Failed); return finished
  for attempt in facts.outstanding:
      observe(child_stream(attempt))          # read-only
      if closed(attempt): settle_attempt(attempt)
      elif attempt_timed_out(attempt, now): settle_attempt_from_cutoff(attempt)
      ensure_child_cancel_intent(attempt)
  facts = derive(run_stream)                  # settlements above are now visible
  if all_steps_terminal(facts) and no_outstanding(facts):
      write_run_verdict(fold(facts))
      end(completed_or_failed_or_cancelled)
      return finished
  if deadline_passed(facts): settle_outstanding(deadline); write_run_verdict(failed, deadline_exceeded); end(Failed); return finished
  for step in ready_steps(facts):
      if input_failure(step, facts) != none: settle_step(step, input_failure(step, facts)); continue
      if step.action == deliver: deliver(step); continue
      if no_capable_candidate(step): settle_step(step, no_candidate); continue
      if all_capable_busy(step): defer(step); continue
      dispatch(step)                          # §8.3, idempotent
  for step in retry_due(facts, now):
      if input_failure(step, facts) != none: settle_attempt(step, attempts_used(step) + 1, input_failure(step, facts)); continue
      if step.action == deliver: deliver(step, attempts_used(step) + 1); continue
      if all_capable_busy(step): defer(step); continue
      dispatch(step, attempts_used(step) + 1) # §8.7
  return TurnDone                             # park tick: no event written
~~~

Four properties are load-bearing:

* **Nothing is held in memory.** Every tick re-derives from the stream, so a takeover, a restart or
  a second server after a crash behaves identically. Memory may cache; it may never decide.
* **Ticks write nothing.** The park tick yields TurnDone with zero appends, so a run that waits for
  hours adds no bytes to its stream and invalidates no cache.
* **The conductor uses only legal ports.** Its own stream for writes, a read-only child-stream port
  for observation, an inbox writer for child admits, a spawner for child creation, and a session
  writer for creation. It never touches another session's store rows and never mutates a projection.
* **Cancellation is processed before observation and dispatch.** Once a cancel is consumed, no
  further step is dispatched. Every outstanding attempt is settled and every child has a durable
  terminal-cancel intent before the one cancelled run verdict. A step verdict already committed
  remains a fact; the run outcome is still cancelled.

### 5.4 Park, and why park is the only honest wait

A terminal end freezes the stream. Therefore:

* a conductor **cannot** "settle and wait" — that would mark the run completed while steps are still
  running, freeze the stream, and lose the run forever;
* a conductor **cannot** park by ending the session and relying on a later wake — Idle after
  interrupted or failed is resumable, but a run that wants to wait for an hour is not a failure;
* a conductor **must** park inside supervision by yielding TurnDone on a coarse tick. The engine keeps
  consuming the same stream, and an interrupt is observed at each outcome, so a parked run is still
  cancellable within one tick.

Park mechanics:

| Property | Value | Rationale |
|---|---|---|
| Tick floor | 100 ms (JOB_TICK_MIN_MS) | responsiveness for cancellation and manual control |
| Tick ceiling | 5 s (JOB_TICK_MAX_MS) | a run may wait 24 h; 5 s is 17k wakeups/day, all no-ops |
| Adaptive sleep | clamp(next_due - now, floor, ceiling), where next_due is the minimum of attempt timeouts, retry backoff, defer budget and run deadline | a run with no outstanding work sleeps the ceiling; a run with a 2 s retry wakes exactly then |
| Events per tick | 0 | park must not grow the stream |
| Interrupt latency | at most one tick | supervision checks the flag at every outcome |
| Lease | untouched: one claim, ordinary heartbeat | a long park is not a crash; the claim count counts claims, not ticks |

The conductor promotes its own inputs. Otherwise a control row admitted while the run parks would
sit unconsumed until the run ended. The meaning of a promoted row on a run stream:

| Row kind | Meaning |
|---|---|
| control/interrupt, or a steer row whose content is exactly "cancel" | cancel the run: no new dispatch; outstanding attempts settle by the effect rule, each cut-off child receives a durable terminal-cancel intent, then one run verdict cancelled and end cancelled |
| control/confirm action `effect-assumption` | resume one eligible needs_operator step exactly once under the accepted operator assertion; see §10.3 |
| any other admitted message | recorded as an operator note on the run stream; no plan mutation. The exception is a second job-marked input, which is invalid_job_input (§5.2) and is never downgraded to a note. |

Plan mutation by steer is deliberately out of scope. A plan is frozen at admit; a change is a new
run with a new slot.

### 5.5 Ending a run

The engine owns the end write: the drain is the sole writer of session/ended, and the engine maps a
driver's final outcome onto the reason. A driver cannot supply the end payload, and a second end
append would break the one-atomic-end rule.

A run's outcome does **not** ride session/ended. The conductor writes **one** evidence/verdict with
gate run (§11.1) before it yields its final outcome. The end reason follows from that outcome:

| Run outcome | Run verdict | Final loop outcome | session/ended.reason |
|---|---|---|---|
| succeeded | passed: true, job.outcome: succeeded | Stopped | completed |
| unverified | passed: false, job.outcome: unverified | Stopped | completed |
| failed | passed: false, job.outcome: failed, job.failed_step?, job.reason? | SoftFailed | failed |
| cancelled | passed: false, job.outcome: cancelled, job.reason: cancelled | Stopped with the terminal-cancel flag | cancelled |
| invalid input | passed: false, job.outcome: failed, job.reason: invalid_job_input | SoftFailed | failed |

unverified ends completed on purpose: the session finished its work, and the reason vocabulary has
no better word. The job-level truth is the verdict, which is where it belongs.

Two consequences:

* the settlement sweep settles a job firing from the run verdict, never from the bare end reason,
  which cannot tell success from an unverified run. A job stream that ends with no run verdict
  settles failed with reason ended_without_outcome, because the conductor's silence is not evidence;
* session/ended is not given a job key by anything. The run verdict is the only outcome record.

The conductor must make the verdict-then-end sequence idempotent. If it crashes after the verdict
and before the end, the next tick sees the verdict, writes no second verdict, and ends the session
with the verdict's outcome. If it crashes after the end, the sweep reads the verdict. A second run
verdict at gate run is ignored (J12).

### 5.6 Cancellation

Cancellation is a terminal close, not a pause and not a failure.

Sequence:

1. The operator admits a control row with idempotency key kian:job:cancel:<run_id>. A duplicate
   cancel is the same row and has no second effect.
2. The conductor promotes the row before observation and dispatch. If a run verdict already exists,
   the cancel is a no-op; the run is already settled.
3. For every outstanding attempt, the parent conductor commits one step verdict before requesting
   child cancellation. A read attempt, or a write attempt with no committed tool/call, receipt or
   other observable effect fact, is interrupted with check cancelled. A write with any such effect
   fact is needs_operator with check cancelled and the effect evidence. An attempt with no child
   session is settled by the same rule from the absence of a child effect.
4. For each cut-off child session, the conductor admits the terminal job-child cancel intent under
   `kian:job:child-cancel:<run>:<step>:<attempt>:<target_epoch>`. The row is accepted, deduplicated,
   or satisfied by a proven terminal child. Any other result parks the conductor and retries the
   same intent; it never skips the intent. A dispatch reservation with no child session needs no row.
5. After every outstanding child has a durable cancel intent or is proven terminal, the conductor
   writes one run verdict with outcome cancelled, reason cancelled, and the final step states. The
   engine then writes exactly one session/ended{cancelled} for the run.

Properties:

* A cancelled run never resumes, never rebinds, never dispatches another step. It is terminal in the
  job sense and in the session sense.
* A cancel that races a step completion is processed before observation, so the run is cancelled
  even if the child had already completed but the conductor had not settled it. A step verdict
  committed before the cancel remains; the run outcome is still cancelled.
* A cancel that races the run verdict: first committed verdict wins. If the run verdict is first, the
  cancel is a no-op; if the cancel row is consumed first, the run is cancelled.
* The parent writes only the child's inbox. The child's own drain consumes the terminal intent at
  its next safe boundary, performs no further model or tool work, and ends session/ended{cancelled}.
  This does not force-kill a process or cancel a wedged provider future; the durable intent is the
  obligation, not a claim of physical preemption.
* A child terminal end that races the intent satisfies it once the parent re-reads and proves the
  child terminal. A later child fact is never folded into an already settled run.
* Cancelling an unknown run admits nothing. Cancelling an already-settled run is an
  `already_terminal` no-op. A missing child session is satisfied because there is no execution
  target. Any other inbox write error or ambiguous result leaves the run unsettled and retries the
  same intent key.
* A cancelled run is never alerted. Only failed runs alert.

### 5.7 Interruption is not failure

An attempt whose child ends interrupted is outcome interrupted. It is never rewritten as failed.
The retry gate decides whether a new attempt is legal:

* effect: read, or a write attempt with no tool/call fact: retry if budget remains;
* effect: write with any tool/call fact: needs_operator, because the effect may have landed;
* no retry budget: the step is settled interrupted and the run fails with reason step_interrupted,
  preserving the attempt's interrupted outcome in the step verdict. The run-level failure names the
  interrupted step; it does not relabel the attempt.

A run session that ends interrupted because its drain was interrupted (crash, shutdown) has no run
verdict and is resumable. It is not settled and not failed by the sweep. On takeover the conductor
re-derives and continues. Only a run with a committed run verdict is settled.

A job-child terminal cancel is different from an ordinary operator interrupt. The latter remains
resumable. A job child consumes `{"terminal":true,"cause":"job_child_cancel"}` and ends cancelled,
so it cannot resume into work for a run that has already settled.

### 5.8 Control drivers and the Router boundary

A session is advanced by exactly one driver. The driver is selected when the session is assembled,
from its committed facts plus the deployment's declared profile:

| Selection fact | Driver |
|---|---|
| job-marked first input | the conductor |
| Router residency in the bundle profile | the Router driver |
| thread lineage from a parent | the worker loop |
| anything else | the ordinary agent loop or the selected harness |

The branches are disjoint. A job run is never a Router session and a Router session never becomes a
job run. A child session has its own driver and is not driven by its parent's conductor. Once
selected, the driver is fixed for the life of the session; a crash, restart or takeover re-selects
the same driver from the same facts. This is J19.

The Router is optional. It is an ordinary session whose driver is the Router driver, and it is the
intent plane, not an execution layer. A cron, a CLI call or an alert can admit a run with no Router
process; later phases add webhook and event triggers. When present, the Router relates to a run in
four ways, all outside the run:

1. **Front door.** Choose the entry: ordinary session, harness session, or job path; choose the job
   or template; decide the approval path.
2. **Client.** Submit a run, read status, and cancel it through the ordinary public surfaces. It
   receives a run id, not a control handle over the conductor.
3. **Plan author.** Produce a candidate plan through the `run_job` bundle tool or select a declared
   job. `run_job` takes `{"job":"<job-id>","plan":<JobPlan>}` and no slot. It reads the committed
   `tool/call` that invoked it and derives
   `slot = "router:<uuid5(router-session, \"kian:router-run:\" + call.id)>"`; a replay of the same
   call therefore resolves one run, while a different call id intentionally resolves a different
   run. The tool is mounted only on the assembled Router session, validates through the same
   admission primitive, admits the row and wakes; it never drives, places or settles the run.
   After admission the Router has no authority over it.
4. **Observer.** Read the same run, step and attempt projection as every other client; summarize,
   escalate, and submit a follow-up run.

The Router may not be a step, drive or settle a run, write a step or run verdict, mutate the frozen
plan, bind a worker, or bypass spawn admission. The conductor never calls the Router to decide a
step; if a step needs model judgment, it is an agent step with its own child session. This is J20:
the Router is a client of a run, not a co-driver.

Scheduling is two-level, and the levels never merge:

| Level | Owner | Decides |
|---|---|---|
| intent | Router, when present | entry, job or template, priority, budget envelope, approval path |
| execution | conductor and placement | step order, placement, retry, deadline, verdict, worker binding |

The Router expresses requirements; it does not place, dispatch, retry or settle. A requirement such
as "exact evidence" or "a worker with capability X" is a plan or limits input, not an instruction to
the conductor.

Entry modes follow from the same rule:

| Request | Plan? | Driver |
|---|---|---|
| chat, agent, harness session | no | that session's own loop |
| job run | yes, frozen at admit | conductor |
| observation or cancel of an existing run | no | the run's existing driver |

Only the job path needs a plan, and the plan need not be written by the caller: a declared job or a
template resolves from config, and later phases admit an inline plan authored by an operator or a
Router. A template is a declared plan with no trigger, so it adds no second planning mechanism.
Provenance is recorded on the first input as plan_source and plan_author; it is audit data, never
authority.

## 6. Identity derivations

All ids are uuid5 over committed inputs, so any process can recompute them from the stream.

~~~text
KIAN_NS                    = 99be60b5-c4d7-52ec-8563-6de7b8697856
job_ns(job_id)             = uuid5(KIAN_NS, "kian:job:" + job_id)
run_session(job, slot)     = uuid5(job_ns(job), "run:" + slot)
run_id                     = job + "@" + slot
run_input_key              = "kian:job:run:" + run_id
spawn_uid(run, step, n)    = uuid5(run_session, "kian:job:step:" + step + ":" + n)
child_thread_id            = uuid5(run_session, "kian:thread:" + spawn_uid)
child_session              = uuid5(child_thread_id, "kian:session")
task_id(run, step, n)      = uuid5(run_session, "kian:task:" + step + ":" + n)
child_inbox_key            = "thread:" + child_thread_id
plan_digest                = "sha256:" + hex(sha256(canonical_json(resolved_plan)))
step_digest                = "sha256:" + hex(sha256(canonical_json(frozen_step)))
alert_job(alert_id)        = "alert." + alert_id
alert_run_id               = alert_job + "@alert:" + failed_run_id
alert_input_key            = "kian:alert:" + failed_run_id
cancel_input_key           = "kian:job:cancel:" + run_id
effect_assumption_key      = "effect-assumption:" + run_session + ":" + step + ":" + prior_attempt
child_cancel_key           = "kian:job:child-cancel:" + run + ":" + step + ":" + attempt + ":" + target_epoch
delivery_key               = "job:deliver:" + run_session + ":" + step
occurrence_id(trigger, o)  = uuid5(KIAN_NS, "kian:job:trigger:" + trigger + ":" + canonical_json(o))
parent_event_slot          = "parent:" + trigger + ":" + occurrence_id
channel_session_event_slot = "event:" + trigger + ":" + occurrence_id
artifact_pair_key          = "job:artifact:" + step + ":" + attempt
~~~

Notes:

* KIAN_NS is a fixed namespace constant. Changing it re-derives every run session id and orphans
  every in-flight run. It is not a configuration knob.
* canonical_json sorts object keys recursively and emits no insignificant whitespace; the digest is
  over those bytes. Two configs that differ only in key order are the same plan.
* resolved_plan includes the job id, the steps with every default filled in, and the limits. The
  digest therefore covers identity and policy, not just prompt text.
* spawn_uid is seeded by the logical triple, not by an event sequence number. That is what makes a
  dispatch replayable after a crash: the plan already fixed the step and the attempt.
* Reusing the child thread and session shapes keeps the ordinary delegation read surface working on
  job children.
* The alert job id is synthetic and derived from the alert declaration; the alert run id is derived
  from the failed run id. Two different failed runs never share an alert run. The alert. prefix is
  reserved: a declared job id may not start with it, so a synthetic alert job can never collide with a
  configured job.
* Parent and event occurrences use canonical JSON in their occurrence id. Their slot formulas are
  frozen admission identities; a different trigger id intentionally creates a different run even
  when two triggers match the same source occurrence.
* `delivery_key` excludes the attempt number so a retry, crash continuation or ADR-087 continuation
  presents one logical message identity to a capable channel adapter.

## 7. Configuration

### 7.1 One declaration surface, several trigger sources

The section is mounted at superagent.jobs; the excerpt below shows its body. It has three lists:
plans, triggers and alerts.

~~~yaml
jobs:
  jobs:
    - id: digest
      limits:
        deadline_ms: 900000
        max_parallel: 1
        prefer: []
        accept_unverified: []
        defer_budget_ms: 300000
        inline_max_bytes: 65536
        max_plan_bytes: 1048576
        max_prompt_bytes: 65536
      plan:
        - id: gather
          action: agent
          requires: [net.unrestricted]
          prompt: |
            Collect today's sources. Return the digest inputs as one
            markdown block, at most 40 lines.
          produces: {name: sources, media: text, max_bytes: 24576}
          timeout_ms: 120000
          retries: 1
          effect: read
          verify:
            - {check: final_message_present}
            - {check: min_tool_results, n: 1}

        - id: compose
          action: agent
          depends_on: [gather]
          inputs: [{step: gather, name: sources}]
          prompt: |
            You are the editor. Use the supplied sources; do not fetch.
          produces: {name: digest, media: text, max_bytes: 24576}
          timeout_ms: 120000
          effect: read
          verify:
            - {check: final_message_present}
            - {check: artifact_within_cap, name: digest}

        - id: deliver
          action: deliver
          depends_on: [compose]
          channel: imessage
          target: {handle: "+8613800000000"}
          content: {from_artifact: {step: compose, name: digest}}
          timeout_ms: 60000
          retries: 1
          verify:
            - {check: delivery_receipt, channel: imessage, target: {handle: "+8613800000000"}}

  triggers:
    - id: digest-morning
      job: digest
      expr: "0 9 * * *"
      tz: Asia/Shanghai
      catch_up: latest
      overlap: skip

    - id: digest-after-parent
      job: digest
      kind: parent
      parent:
        job: source-digest
        outcomes: [succeeded, failed]

    - id: digest-after-main
      job: digest
      kind: event
      event:
        source: channel
        channel: github
        match: {topic: main}

  alerts:
    - id: digest-failed
      on_failure_of: digest
      channel: wechat
      target: {user_id: "oUSER@im.wechat"}
~~~

One alert per failed run needs no repeat knob: the alert input row's idempotency key is
kian:alert:<failed run id>, so a re-driven conductor cannot alert twice and a second failure is a
second run id.

limits is the whole job's budget and defaults; it is not a plan node:

| limits field | Default | Meaning | Section |
|---|---|---|---|
| deadline_ms | 1800000 | Wall-clock budget for the entire run, measured from the run input's ts. | §8.8 |
| max_parallel | 1 | Work-slot ceiling for one run, accepted in 1..=32; only read agent attempts may overlap. | §8.2 |
| prefer | [] | Job-wide default for every step's prefer list. A step's own list wins outright. | §9.3 |
| prefer_capabilities | [] | Job-wide default for every step's capability preference. A step's own list wins outright; an empty step list inherits this one. | §9.3 |
| accept_unverified | [] | Producer steps whose unverified outcome still satisfies a dependent. The run outcome becomes unverified, never succeeded. | §8.1 |
| defer_budget_ms | 300000 | How long a step may wait for a capable but busy worker before failing no_candidate, or for an unsettled cross-run dependency before settling dependency_failed. | §9.4 |
| inline_max_bytes | 65536 | Largest artifact a step may inline into an agent consumer's task message. Larger artifacts may feed a deliver step by reference, but not an agent input. | §12.4 |
| max_plan_bytes | 1048576 | Maximum canonical plan size at load. | §7.5 |
| max_prompt_bytes | 65536 | Maximum bytes of one agent step's prompt at load. | §7.5 |

Two structural decisions:

**(a) A job carries no trigger; a trigger names a job.** Configured `kind` is one of `cron`,
`parent`, or `event`; `alert` remains synthetic-only. A cron trigger is lowered into the existing
schedule vector, so the durable cursor, claim-firing, misfire/catch-up, overlap policy, coalescing,
settlement sweep and schedule CLI apply unchanged. Parent, channel and session triggers are observed
by the job trigger coordinator in that fixed admission order; they are not cron schedules and own no
second scheduler. A trigger only admits a run; the conductor is always its driver
([ADR-094](decisions/ADR-094-event-and-parent-triggers.md)).

**(b) The job's resolved runtime form is a frozen value, not a live reference.** At trigger resolve
time the tick loop canonicalizes the plan and embeds it in the input row (§5.2). Editing jobs.jobs
afterwards changes only future runs. Editing a trigger's expr or tz resets that trigger's cursor as
the scheduler contract specifies; editing a plan does not touch any cursor because no cursor belongs
to a plan.

### 7.2 Step schema

| Field | Type | Default | Meaning |
|---|---|---|---|
| id | string | — | Step identity inside the plan; also the artifact namespace and the gate suffix. |
| action | agent or deliver | agent | agent: a child session bound to a worker. deliver: an in-conductor channel action. |
| prompt | string | — | Required for agent. The task message's verbatim body, plus the frozen inputs. |
| requires | string[] | [] | Capability names the worker must declare: at most 16, at most 64 bytes each, first character [a-z0-9], then [a-z0-9._-]. [] = any worker. |
| pin | string | absent | Exact worker id. When present, requires must be a subset of that worker's declared capabilities at dispatch (V6). Named pin to match the existing exec_worker verb. |
| allow_offline | bool | false | Admit an Offline worker as the last-ranked candidate. Default false: a step cannot progress without tools, so dispatching to an offline worker is a guaranteed timeout. |
| prefer | string[] | the job's limits.prefer, else [] | Worker ids this step would rather run on, in order; a soft tie-break inside the deterministic sort key. Absent or unrecognized ids rank nothing and never fail a load. Distinct from pin, a hard constraint. |
| prefer_capabilities | string[] | the job's limits.prefer_capabilities, else [] | Capability names whose declaring worker this step would rather run on, in order; a second soft tie-break that ranks after prefer. At most 16 names, each a capability name, unique in one list (V39). An undeclared name ranks nothing and never fails a load: this is a preference, never an eligibility filter. |
| depends_on | string[] | [] | Step ids that must reach a success outcome first (§8.1). |
| depends_on_runs | run-ref[] | [] | Exact `{job, slot, step, accept_unverified?}` cross-run gates. The target run id is `job@slot`; omitted when empty (§8.1). |
| inputs | ref[] | [] | {step, name} artifact references; the producer's produces.name must exist (V5) and the producer must be a dependency (V29). |
| produces | object | absent | {name, media: text or binary, max_bytes, selector?}. At most one per step. Binary media requires `{tool, artifact_name}`; text media forbids selector. |
| output_schema | object | absent | Closed roster schema vocabulary over the child's final assistant text, at most 8 KiB canonical JSON. |
| timeout_ms | u64 | 300000 | One attempt (§8.6). The parent conductor enforces it by settling the attempt and admitting a terminal child-cancel intent. |
| retries | u8 | 0 | Extra attempts: total = retries + 1, at most 5 (V8). |
| effect | read or write | read | The retry gate (§10). A write with retries > 0 and no idempotent: true is a config error (V7). Deliver is always write. |
| idempotent | bool | false | Declares that repeating the effect is harmless. Only meaningful for effect: write. |
| verify | check[] | see §11.6 | Declarative predicates over the attempt's own facts. |
| on_failure | halt or continue | halt | halt: the run fails at this step once the step is terminal. A retryable failure first consumes its retry budget; halting before that would make retries meaningless. A terminal step failure halts the DAG; independent steps do not start. continue: independent steps still run; the run ends failed (not succeeded) unless the step is optional. |
| optional | bool | false | With on_failure: continue, a failed optional step does not fail the run. Requires on_failure: continue (V28). |

deliver steps use instead: channel (required), target (required, the channel's target shape), content
({text} or {from_artifact: {step, name}}, exactly one), timeout_ms, retries and verify. They have no
requires, no pin, no prefer, no allow_offline, no produces and no output_schema. effect is write and
idempotent is false; a successful delivery is proven by its receipt, not by a repeat-safe flag.

A binary producer is an ordinary committed child-side tool receipt selected by the frozen plan:

~~~yaml
produces:
  name: report
  media: binary
  max_bytes: 262144
  selector: {tool: artifact_put, artifact_name: report}
~~~

The selected `tool/call` and successful `tool/result` pair must be unique, and the result's
`content.output` must carry `{"name":<artifact_name>,"artifact":{"id","size","media_type"}}`.
Binary artifacts may feed deliver steps by reference; they may not be inputs to agent steps.

Publishing is not an action. A publishing step is an agent step with a prompt that uses the publish
tool; the tool's own contract owns the publish sequence and its receipt, and the step declares
publish_ok as its evidence (V33). The tool takes no arguments: it derives the run, the step, the
attempt, the base commit and the patch bytes from the committed streams. A new plan that names
action: publish is refused (V32); the retired action survives only for frozen-plan replay
([ADR-084](decisions/ADR-084-publishing-is-a-tool-not-a-job-action.md)).

### 7.3 Canonicalization and the digest

canonical_json(value) = recursively sorted object keys, no insignificant whitespace, UTF-8, arrays
in declared order. resolved_plan has every default filled in. plan_digest is
"sha256:" + hex(sha256(canonical_json(resolved_plan))). Consequences:

* defaults are part of the digest: a run admitted before a default changed is not the same plan;
* the frozen plan can be re-digested by an operator and compared to the stream, which is how
  "explain this run" is answered without trusting the config file;
* the step digest is over the frozen step, so a re-drive produces byte-identical prompts and
  dispatch records.
* `depends_on_runs` is omitted when empty, preserving existing canonical plan bytes. When present,
  every entry and its `accept_unverified` default is part of the frozen step and plan digest.

### 7.4 Validation

Plan rules run at config load for declared jobs and in the shared admission primitive for inline or
Router-authored plans. They refuse the whole plan with a path-qualified message. Nothing is
validated lazily except where stated. Unknown fields are refused on every struct.

| # | Rule | Refusal |
|---|---|---|
| V1 | Job id shape: at most 64 bytes, first character [a-z0-9], then [a-z0-9._-]. Step ids have the same shape. | invalid job id / invalid step id |
| V2 | Job ids unique. Trigger ids unique among all triggers and schedules known to the runtime. | duplicate job id / duplicate schedule id |
| V3 | Plan non-empty and at most 32 steps. Step ids unique. Every agent step declares prompt. | invalid plan |
| V4 | depends_on is a subset of the plan, has no self-edge and no duplicate entry, and is acyclic. | cycle in depends_on / duplicate dependency |
| V5 | Every inputs[i] names a producer step that declares produces with that name. Artifact names are unique per producer. | unknown artifact / duplicate artifact |
| V6 | requires is a valid capability list (at most 16, each at most 64 bytes). With pin, the pin is a declaration, so it is never a load error: the conductor checks requires is a subset of the pin's declared capabilities at selection and refuses pin_unknown or pin_ineligible at dispatch. Config therefore loads offline. | invalid capability (load) / pin_unknown, pin_ineligible (dispatch) |
| V7 | effect: write with retries > 0 requires idempotent: true. Deliver is exempt only because its retry gate is receipt-based. | write effect must be idempotent to retry |
| V8 | retries at most 5; timeout_ms at least 1000; timeout_ms * (retries + 1) <= deadline_ms. | budget cannot be spent |
| V9 | deadline_ms at least 60000 and at least the largest step timeout. | invalid deadline |
| V10 | max_parallel is in 1..=32. The effective ceiling is min(max_parallel, plan step count). | invalid max_parallel |
| V11 | produces.max_bytes in 1..=262144; media is exactly text or binary. | invalid artifact cap/media |
| V12 | Every alerts[].channel differs from every deliver step's channel in the alerted job. | alert channel must be independent |
| V13 | Every trigger's job exists. A cron trigger uses catch_up skip or latest and overlap skip. A parent or event trigger disables every cron-only field rather than ignoring it. | unknown job / invalid trigger policy |
| V14 | Every step is reachable from a root; no orphan subgraph. | unreachable step |
| V15 | A lowered cron trigger uses overlap: skip and max_concurrent 1. A job may have additional parent/event triggers; their occurrence identity keeps those runs distinct. | duplicate trigger / unsupported overlap policy |
| V16 | deliver steps: channel, target and content present; content exactly one of {text} or {from_artifact}; no requires/pin/prefer/prefer_capabilities/allow_offline/produces/output_schema; channel known to the channel registry at load; target shape valid for that channel; when the deployment exposes the channel adapter's media capability, the plan is refused at load if that adapter cannot accept the selected artifact media, otherwise the conductor refuses the delivery before any intent or send with `delivery_media_unsupported` (§8.4); effect is write; idempotent false; retries at most 5. | unknown channel / invalid target / unsupported delivery media / invalid deliver step |
| V17 | output_schema is a JSON object of at most 8 KiB canonical JSON, accepted exactly by the roster validator's closed keyword and type vocabulary. Unknown keywords, malformed values, non-object schemas and values outside the subset are refused. | invalid output_schema |
| V18 | Prompts and schema strings contain no literal matching the secret redactor's patterns. | prompt contains a secret-shaped literal |
| V19 | A job with no trigger is valid (manual-only); recorded, not an error. | — |
| V20 | Every alerts[].on_failure_of names a declared job, and every trigger's job exists. A declared job id may not start with alert. (V31), so an alert declaration cannot name a synthetic alert job; a synthetic alert job has no alert declaration and no trigger, so an alert cannot chain. | unknown job / alert chain refused |
| V21 | Every step resolves to at least one check after defaults. The only exception is an agent step listed in limits.accept_unverified with verify: [] exactly; that step settles unverified if its child completes and failed if it does not. A deliver step can never have verify: []. Every accept_unverified entry must name an agent step in this plan; an unknown entry or a deliver step refuses load. | plan declares no evidence |
| V22 | prefer entries are non-empty, at most 128 bytes, unique within one list. | invalid prefer list |
| V23 | For every text artifact edge into an agent step, the producer's max_bytes is at most limits.inline_max_bytes. A deliver step's from_artifact edge is exempt because it reads by reference. A binary artifact may never be an input edge to an agent step. | agent input exceeds inline cap / binary agent input refused |
| V24 | canonical_json(resolved_plan) is at most limits.max_plan_bytes. | plan exceeds size cap |
| V25 | Every agent prompt is at most limits.max_prompt_bytes. | prompt exceeds size cap |
| V26 | The derived child task message is at most 1 MiB; a plan that would exceed it is refused at load, not truncated at dispatch. | task message exceeds cap |
| V27 | Every check name is in the closed set of §11.2 and its parameters validate; artifact_within_cap names a produces on the same step or an input; delivery_receipt names a deliver step's channel and target; report_matches_schema is parameterless. no_candidate, binding_conflict, timeout, cancelled, artifact_unavailable, artifact_digest_mismatch, delivery_key_unsupported, delivery_media_unsupported, dependency_failed and effect_gate are conductor-added and are never declarable in verify. | invalid check |
| V28 | optional: true requires on_failure: continue. | optional step must continue on failure |
| V29 | Every inputs[i].step is a direct or transitive dependency of the consuming step. | input is not a dependency |
| V30 | A declaration requesting a policy whose phase in §17.4 is not implemented by the running build is refused at load rather than silently degraded. | phase_unavailable |
| V31 | Alert ids match the job-id shape, are at most 58 bytes so alert. plus the id fits V1, and are unique; at most one alert declaration names the same job; the channel is known at load and the target validates for it; a declared job id may not start with alert., which is reserved for synthetic alert jobs. | invalid alert / duplicate alert / reserved job id |
| V32 | No step declares the retired action publish. A publish is an agent step that calls the publish tool (§7.2), and a plan that names action: publish is refused before any publish-specific capability could be read. The publish field is refused on any step that is not the frozen publish action. | invalid action / invalid publish step |
| V33 | publish_ok is allowed only on an agent step that declares exactly one step input (the patch it publishes) and retries: 0, and a plan declares at most one such step. A publish is never retried: a second publish could not tell a landed write from a missing one. | invalid publish step |
| V34 | A step with output_schema includes report_matches_schema by default and cannot omit, duplicate or parameterize it. report_matches_schema without output_schema is refused, and output_schema on a deliver step is refused. | invalid structured-output check |
| V35 | An inline or Router-authored plan has exactly `{id, limits, steps}` at the top level, contains no trigger, alert, provenance or job key, and `plan.id` equals the requested job id byte-for-byte. An inline file is one YAML document; JSON is accepted as a YAML subset. | invalid inline/router plan |
| V36 | A binary produces declares exactly `selector: {tool, artifact_name}`, `selector.artifact_name` equals `produces.name`, and no text produces declares selector. Binary artifacts may feed only deliver steps in this phase; the selected channel adapter must declare the media class, refused at load when the deployment exposes adapter capability and otherwise by the conductor before any intent or send with `delivery_media_unsupported`. | invalid binary artifact |
| V37 | Parent triggers have a declared source job and a non-empty, duplicate-free outcome subset; event triggers have exactly one `channel` or `session` source with the closed matcher/kind shape; every trigger id is unique across schedules and jobs; a disabled trigger is validated but observes nothing. Source-parent self-reference, the reserved `alert.` prefix and every declared parent-job cycle are refused. | invalid parent/event trigger / trigger cycle |
| V38 | Every depends_on_runs entry names exactly one `(job, slot, step)` with a non-empty exact slot and no selector or unknown field; duplicates on one step, self-job references and cycles in the declared job graph are refused. A target job absent from current config is allowed because its exact historical run may exist. `accept_unverified` defaults to false. | invalid run dependency / dependency cycle |
| V39 | prefer_capabilities holds at most 16 names, each a capability name, unique within one list. An undeclared name is not an error: placement ranks it nothing. | invalid capability preference |

V21 deserves its own sentence: a plan that cannot produce evidence is not a plan, it is a prompt
with extra steps. Evidence is the reason. The single exception is an explicit, named acceptance of
an unverified producer; it is never a global switch.

### 7.5 The trigger and the frozen config

A trigger is lowered at load into the runtime's schedule vector. The lowering preserves the durable
cursor and the settlement sweep; it changes only the target of the turn. The target names a job id.
A trigger is disabled by enabled: false; a disabled trigger is validated and listed but never fires.
A job with no trigger is manual-only.

The job's resolved runtime form is frozen at resolve time: the plan object in the input row is the
canonical plan with defaults filled in and the digest computed. The config file is never read again
by a live run. Deleting a job stops future triggers; in-flight runs continue from their frozen
plans. Editing a plan changes only new slots.

## 8. Readiness, dispatch, observation, retries, deadlines

### 8.1 Readiness is a pure function

~~~text
ready(step, facts) :=
      attempts_used(step) == 0
   and step has no dispatch record or step verdict for attempt 1
   and every d in step.depends_on: outcome(d) in SUCCESS
   and every r in step.depends_on_runs: run_dependency(r, facts) == satisfied
   and run not halted and run not cancelled and deadline not passed

retry_due(step, facts, now) :=
      attempts_used(step) > 0
   and last_outcome(step) in {failed, timed_out, interrupted, invalid_output}
   and attempts_used(step) <= step.retries
   and now >= last_verdict_ts(step) + min(2000 * 2^(attempts_used(step) - 1), 60000)
   and step has no dispatch record or step verdict for attempt attempts_used(step) + 1
   and every d in step.depends_on: outcome(d) in SUCCESS
   and every r in step.depends_on_runs: run_dependency(r, facts) == satisfied
   and run not halted and run not cancelled and deadline not passed
   and the effect gate permits another attempt
   and not artifact_failed(step)

artifact_failed(step) := the last settled attempt's verdict carries artifact_unavailable or
                         artifact_digest_mismatch

run_dependency(r, facts) :=
      lookup_exact_run(r.job, r.slot)
   -> satisfied | pending | failed | unreadable

SUCCESS := { succeeded } union { unverified | producer is in limits.accept_unverified }
~~~

unverified is deliberately not in SUCCESS by default: a downstream step that consumes an
unverified artifact is building on nothing. But a plan may declare limits.accept_unverified for the
editorial case ("a digest with no receipts is still worth sending, but the run must not claim
success"). Even then the run's outcome is unverified, never succeeded.

A step that cannot be readied because an in-plan `depends_on` dependency failed is skipped, not attempted:

* if the step is optional and on_failure: continue, the skip does not fail the run;
* otherwise a skipped required step fails the run with reason dependency_failed;
* a halted run stops dispatching but never stops observing. Outstanding attempts still settle and
  are recorded, so the stream explains what was in flight when it halted.

Inputs are checked immediately before dispatch by `input_failure(step, facts)`, which returns none,
artifact_unavailable (missing, unreadable or over cap) or artifact_digest_mismatch (readable bytes
whose sha256 differs from the ref). A ready step with a non-none result is settled failed with that
check; it is not placed, it creates no child, and it is never silently replaced by an empty string or
a truncated prompt. The same pre-check runs before a retry dispatch, so a vanished input cannot
consume the retry budget. An artifact failure is terminal for the step: the stream cannot heal a
missing ref or altered bytes, so the step settles failed and is not retried.

A cross-run dependency names one exact `(job, slot, step)`; no latest-run, version or wildcard
lookup exists. With `accept_unverified:false`, it is satisfied only by a committed target run
verdict whose plan digest matches, a succeeded target run and a succeeded exact target step. With
`accept_unverified:true`, the pair may instead be an unverified target run and unverified exact
target step. A committed failure makes the edge failed; a missing verdict is pending; a read error
is unreadable. Pending and unreadable consume no attempt and no work slot. At the defer bound the
consuming step settles failed with conductor-added `dependency_failed`; at the run deadline the
deadline reason takes precedence. An exact lookup back to the consuming run, or a lookup chain that
revisits a run, refuses `dependency_cycle`
([ADR-096](decisions/ADR-096-cross-run-dependencies.md)).

A parent-trigger occurrence and a `depends_on_runs` entry name the same exact `job@slot` identity,
but trigger causality and dependency readiness remain separate facts. A parent-triggered run does
not inherit artifacts or budgets, and matching the trigger source does not silently satisfy a
dependency.

### 8.2 Ordering

Ready steps dispatch in plan declaration order, never in DAG-topological order. Two runs of the same
plan therefore dispatch in the same order, which makes the streams diffable.

`max_parallel` is a work-slot ceiling in 1..=32. A step with effective effect `read` is a parallel
work unit. A write agent step and every deliver attempt are exclusive: each starts only when no
other work unit exists, blocks every other start while in flight, and still occupies one slot.
This preserves the serial write/effect boundary while allowing read fan-out
([ADR-095](decisions/ADR-095-parallel-step-execution.md)).

A work unit is committed work, not merely a live child: an outstanding dispatch record, a live
child left by a settled attempt, and an outstanding `job.deliver` intent each count exactly once
by `(step, attempt)`. A reservation counts before the child exists. One tick may advance several
independent steps, but each step advances at most once: settle, first dispatch, or one due retry.
Observation folds every outstanding attempt in plan declaration order, and a halted run continues
settling work already in flight while starting no new work. Read candidates are considered in plan
declaration order, and each successful reservation updates the remaining slot count and busy-worker
set before the next candidate is placed.

### 8.3 Dispatch: the exact sequence for an agent step

For one ready step in the deterministic candidate order, attempt n:

1. **Select placement** (section 9). This yields one worker id or a refusal (no candidate, all busy,
   pin unknown, pin ineligible). A refusal never creates a child.
2. **Derive** spawn_uid, child_thread_id, child_session and task_id (section 6). The spawner derives
   the child inbox key from child_thread_id when it admits.
3. **Check for an existing dispatch record** at that identity on the run stream. If present, this is
   a re-drive only when its step digest, attempt and task message match the frozen step; otherwise it
   is a child_identity_conflict and the run fails without adopting the record. A matching record
   skips to step 6 with the committed placement. This check is what makes the sequence idempotent; it
   costs one scan of the run's own stream.
4. **Check identity conflicts.** If child_session already exists with a different task, or the
   derived thread id is already bound to another parent, refuse child_identity_conflict and fail
   the run. Never adopt or overwrite another session.
5. **Commit the dispatch record**: one thread/started on the run stream carrying the child thread id,
   the parent run session, the worker's session id, the child task message, exec_worker, and the
   additive job key {run, step, attempt, step_digest, effect, candidates, rationale}. The worker's
   session id is the derived child_session. The record is a dispatch reservation, not the live
   binding: spawn admission is the sole binding authority, so a refused spawn leaves a reservation
   with no binding and no child, and there is no separate binding map. Parent-side write before any
   child write is what a takeover re-reads.
6. **Create the child**: create the session if the assignee differs, bootstrap it if a bootstrap is
   mounted, admit the task row under the thread-scoped key thread:<child_thread_id>, then wake the
   child. Each of the four is independently idempotent: create-if-absent, bootstrap-keyed,
   admit-keyed, wake-advisory.
7. **Record the attempt as in flight** - nothing to write: the dispatch record is the fact. The
   conductor's derived state sees "dispatched, no terminal fact yet" and observes it next tick.

A thread/started written here is a dispatch reservation, not proof that a live child exists. If the
spawn is refused after the record, the record remains as the attempt's fact, the attempt settles
failed, and no child is reported by status or by any projection. A re-drive may re-attempt creation
for the same attempt; it never adopts an unrelated child.

Two ordering rules that are easy to get wrong:

* **Never admit the child before the dispatch record.** A child that exists without a parent-side
  record is unreachable from the run after a crash: the run cannot derive its identity because it
  never committed the triple. The record-first order makes every crash window recoverable.
* **Never select a placement at dispatch time and again at retry time.** A retry is a new attempt:
  new selection, new record, new child. Reusing a selection across attempts would be a rebind.

If the spawner refuses before a child exists (binding_conflict, pin_ineligible, identity_conflict),
the attempt is settled failed with a check naming the refusal. The dispatch record remains as the
attempt's fact. A retry, if budget remains, is a new attempt and selects again; the refused worker
is ranked after untried workers (section 9.3). A stale busy view can therefore cost one attempt; a
plan that expects contention declares retries: 1.

### 8.4 Dispatch: the deliver action

A deliver step has no placement and no child. It does not write thread/started. The conductor invokes it directly from the tick; a deliver step is never passed to placement or to the no_candidate check. Its sequence is:

1. Derive call_id = job:deliver:<step>:<attempt>.
2. If the run stream already has a receipt or a result for this call_id, this is a re-drive: reuse
   them and settle from the receipt when one exists, otherwise from the result's disposition
   (section 13.5). A result without a receipt is not evidence of delivery.
3. Read the committed delivery intent when one exists. A retry copies its exact channel, target,
   shaped content, content sha256, `delivery_key` and, for a binary delivery, the exact attachment
   bytes; it never re-reads the source artifact, re-shapes content or re-resolves the target.
4. Check adapter capability before any intent or send. A keyed job delivery to an adapter that does
   not support logical idempotency settles the attempt failed with conductor-added
   `delivery_key_unsupported`, creates no tool/call, performs no send and consumes no retry budget.
   A binary job delivery to an adapter that does not accept the artifact's media class settles the
   same way with conductor-added `delivery_media_unsupported`.
5. Apply the effect gate (section 10): a deliver is a write, but its receipt is its proof. If an
   earlier attempt for this step has an intent, no receipt, and no result that reports not_started,
   the current attempt must not be dispatched; the earlier attempt is needs_operator and the run
   halts.
6. Resolve content for a first attempt: literal text, or read the artifact by reference and verify
   its sha256 and cap. For a binary artifact, verify the blob is readable and its bytes reproduce
   the declared id, size and media type. A missing, over-cap or mismatched artifact settles the
   attempt failed before any intent is written; no send starts.
7. Shape the first attempt's content through the channel's policy: allowlist, echo guard, splitting, truncation
   policy. Shaping is deterministic for a frozen target and policy.
8. Append tool/call with call_id, tool job.deliver, the shaped content digest, exact shaped content,
   the stable `delivery_key` and, for a binary delivery, the verified attachment
   `{media_type, size, sha256, base64}`. The intent is durable before the adapter is called.
9. Call the channel adapter's send with the logical key; a binary delivery passes the exact verified
   bytes.
10. On a delivered disposition: append channel/delivered with call_id, attempt, channel, target,
   policy, words, parts_sent and parts_total, then append tool/result ok with the same call_id.
11. On an error disposition: append tool/result with ok: false, the disposition, channel, target and
   call_id; settle per section 13.3.

The receipt is not a return value that can be lost with the process. It is an event. The result after
it is a convenience for readers; the receipt is the commit point.

### 8.5 The child task message

The message is a pure function of the frozen step and the frozen text inputs:

~~~text
[kian-job] run=<run session id> step=compose attempt=1
[kian-job] You are one step of a plan. Do only this step.

<the step's prompt, verbatim>

Inputs:
- sources (text, 8123 B):
<the artifact text, verbatim>

Report when done: one short paragraph plus any tool evidence you relied on.
~~~

Properties:

* the header lines are content, not structure: the child needs no job parser and cannot be confused
  about its role. They are also the strippable marker for a synthetic message.
* no digest, no artifact ref, no plan, no candidate list, no timestamp and no slot token is
  present. The run identity is the session uuid, not the slot-bearing run id. The child sees
  identity, prompt and inlined text only. J13.
* the artifact text is inlined only when it is media: text and under limits.inline_max_bytes.
  Otherwise the plan is invalid at load (V23); the conductor never truncates an input.
* no live config value appears: the step is frozen, so a re-drive is byte-identical.
* the message is stored in thread/started.task, so a mismatch after a config edit is visible rather
  than silently different.
* the message is at most 1 MiB (V26); a plan that would exceed it is refused at load.

### 8.6 Observation, settlement, and the honesty boundary

Each tick, for every dispatched agent attempt without a terminal fact, the conductor reads the
child's stream through a read-only child-stream port and derives:

| Fact | Source |
|---|---|
| started / alive | the child's liveness: released for completed, cancelled or rotated; live for failed, interrupted or awaiting input; never started when there is no created session and no admitted input |
| last activity | the maximum event timestamp on the child stream, 0 if empty |
| report | the child's completion summary plus its final message |
| artifacts | for text, the last assistant message with non-empty text and no tool calls; for binary, the unique committed producer receipt selected by `produces.selector` |
| delivery receipt | channel/delivered on the child's stream for an agent-driven reply, or on the run's stream for a deliver step |

Settlement writes exactly two facts for an agent attempt, in this order:

1. The artifact pair, if the step produces an artifact (section 12.3). It must be committed before
   the verdict so the check can read it.
2. evidence/verdict on the run stream: gate step:<id>, passed, checks, attempt, and the additive job
   key {run, step, attempt, outcome}. Failed checks name a detail.

The attempt outcome is derived from the verdict plus the child's end reason and the effect gate:

* passed and child completed: succeeded;
* verify is empty and the step is in accept_unverified, child completed: unverified;
* child completed but a check failed: failed;
* child ended failed or released other than completed: failed;
* child ended interrupted: interrupted, unless a write attempt has a tool/call fact, which is
  needs_operator;
* no terminal fact by timeout: timed_out, unless a write attempt has a tool/call fact, which is
  needs_operator;
* `report_matches_schema` fails: invalid_output.

At `dispatch_ts + timeout_ms`, capped by the run deadline, the parent conductor is the only
authority that cuts off an attempt. It first reads the child stream and commits one step verdict:

* a child already carrying a terminal fact is settled from that fact, not from the timeout;
* a read step with no terminal fact is `timed_out`;
* a write step with no committed `tool/call`, receipt or other observable external-effect fact is
  `timed_out`;
* a write step with any committed `tool/call`, receipt or other observable effect fact is
  `needs_operator`; a `tool/result` is not required to make a `tool/call` effect-uncertain;
* a write step whose child stream cannot be read at the cutoff is `needs_operator`.

The conductor then admits a terminal child-cancel intent under the child-cancel key and may retry
or settle only after that intent is accepted, deduplicated or proven unnecessary by a terminal
child. A child blocked inside a tool or provider future consumes the intent at its next safe
boundary; this contract does not claim physical process termination. A settled attempt never folds
a later child fact into its outcome. The still-live child continues to occupy its worker and one
work slot until it ends or releases the binding
([ADR-091](decisions/ADR-091-enforced-step-timeout-and-child-cancellation.md)).

### 8.7 Retries

An attempt is retried iff all hold:

1. its outcome is in {failed, timed_out, interrupted, invalid_output}; never succeeded, unverified,
   needs_operator or skipped;
2. attempts_used(step) <= step.retries;
3. the effect gate passes: read always; write only if idempotent: true or the previous attempt
   provably did not reach the effect (section 10.2);
4. the run deadline has not passed and the run is not cancelled.

Backoff is derived, not stored: next_attempt_due = last_verdict_ts + min(2000 * 2^(n-1), 60000).
Here n is the number of the attempt that just settled, so the first retry waits 2 s and the fifth
waits 32 s. Because it is a pure function of the verdict's timestamp, a takeover computes the same
due time and does not need a timer table.

Caps: retries at most 5 (V8), the deadline, and the retry predicate itself. A step whose
attempts_used equals retries + 1 is terminal with its last outcome. There is deliberately no second
run-wide dispatch cap at sum(retries + 1): that is already the maximum number of attempts the plan
can request, so a cap at the same value could never bind. The deadline is the only additional
run-wide bound, and it is enforced at section 8.8. No retry path loops.

A retry does not re-run a settled attempt, does not rewrite its verdict, and does not reuse its
child. It is a new attempt with a new child, a new placement and a new verdict. A retry that selects
a worker whose earlier child is still live defers; it does not fail immediately and does not create
a second binding.

### 8.8 The run deadline

deadline_ms is measured from the run input's timestamp, not from the first dispatch, so time spent
waiting for a worker counts against the run. That is what an operator means by "the digest must be
out by 09:15".

On expiry:

* no new dispatch;
* every outstanding attempt is settled by the cutoff rule above;
* every cut-off child receives the durable terminal child-cancel intent before the run verdict;
* the run verdict is failed with reason deadline_exceeded;
* the run ends failed. The child's own drain ends cancelled at its next safe boundary; physical
  process termination is not claimed.

The deadline is a run bound and is never applied to an individual step; timeout_ms owns that. The
two clocks can never double-bound one wait.

## 9. Placement

### 9.1 What placement is allowed to decide

Placement answers exactly one question: which execution site performs this agent attempt? It may not
change the prompt, the checks, the timeout, the artifact caps, or the order. Everything placement
sees is the frozen step, the read-only worker catalog, and the catalog's live binding hint. If a plan
wants a different prompt on a different machine, it declares two steps with different requires.

### 9.2 The candidate set

~~~text
candidates(step, catalog) :=
    if step.pin:      { w in catalog | w.id == step.pin and step.requires subset w.capabilities }
    else:             { w in catalog | step.requires subset w.capabilities }

admissible(step, catalog, attempt) :=
    candidates(step, catalog)
      minus { w | w.state == Offline }                 unless step.allow_offline
      minus { w | w is named by an outstanding dispatch record }
      minus { w | catalog.live_binding(w) is non-empty }
~~~

The catalog is read-only, disposable, and returns no events, no rows and no wakes. Capabilities are
sanitized declarations. Two properties are inherited and stated because the requirements depend on
them:

* **Capability is a declaration, not authority** (J15). A worker that declares net.unrestricted but
  lacks the network is simply a step that fails. Nothing in the selector can grant or verify a
  privilege. Selection is eligibility; enforcement stays with the worker's tool grants and sandbox.
* **An offline worker is still a valid binding target** for a session, but a job step cannot
  progress without tools. An Offline worker is admitted only when the step declares
  allow_offline: true. That default is what makes "no available worker" true at refusal time
  instead of by a long timeout.

The busy exclusion covers both a committed reservation whose attempt has no verdict and a worker
whose referenced child is still live. A reservation therefore counts before its child session
exists; `NeverStarted` is not free capacity. The catalog live-binding half is a hint, not authority.
Spawn admission remains the only 1:1 refusal authority. A stale view can select a busy worker, the
spawn refuses binding_conflict, and the attempt settles failed with that check; placement never
creates a second binding.

The repeat rule is a **preference**, not an exclusion:

~~~text
tried(w, step) := w is the worker of an earlier attempt of this step in this run
                  whose outcome was not succeeded
~~~

A tried worker is admissible again once it is otherwise free. The sort prefers untried workers, but
it never forbids the only free worker. While the earlier child is still live, 1:1 makes that worker
busy and the retry defers. Once the child ends and the binding is released, a retry can use it. This
is what makes a retry possible on a single-worker fleet after the first child releases, and why a
wedged child blocks that retry until the deadline instead of allowing a second binding.

If admissible is empty, distinguish four cases:

| Case | Test | Result |
|---|---|---|
| no capable worker | candidates is empty | instant no_candidate; no child; attempt failed |
| all capable workers are offline | candidates nonempty, every candidate is Offline, allow_offline false | instant no_candidate; no child; attempt failed |
| all remaining candidates are busy | candidates nonempty, and every candidate that passes the offline filter is reserved by an outstanding attempt or has a live binding | defer, no verdict, until defer_budget_ms |
| pin unknown or ineligible | pin not in catalog, or requires not subset of its capabilities | instant no_candidate; no child; attempt failed |

A deferral writes nothing: no verdict, no dispatch record, no child. It is a next_due_ms in the
status projection only. After defer_budget_ms, the attempt settles failed with check no_candidate and
detail all_busy. If retries remain, the next attempt selects again; the run fails only when the step
is terminal with no retry left. This is the only wait in placement, and it is distinct from a step
timeout and from a run deadline.

### 9.3 The order

~~~text
sort key := ( state_rank, tried_rank, declared_rank, capability_rank, id )
state_rank     := Online=0, Draining=1, Offline=2, Unknown=3
tried_rank     := never tried=0, tried=1
declared_rank  := index in the step's prefer, else the job limits.prefer, else usize::MAX
capability_rank:= earliest index in the step's prefer_capabilities, else the job
                  limits.prefer_capabilities, that this worker declares, else usize::MAX
id             := byte order, only to make the order total
~~~

capability_rank is a preference over declarations, not a filter: a worker that declares none of the
names is still a candidate, and a name no worker declares ranks everyone equally, so a typo costs a
preference and never a run ([ADR-131](decisions/ADR-131-capability-aware-placement-preference.md)).

"Most recent success" is deliberately not in the key. It would make placement depend on hidden
global history, make two runs of the same config non-diffable, and starve a worker that had one bad
day. Stickiness is expressed explicitly with prefer; a plan that wants a machine names it.

### 9.4 Busy, refusal, and the defer budget

* **A capable worker with a committed reservation or live binding is not a candidate for this
  attempt.** A reservation is busy before the child exists, and a settled attempt does not free a
  worker whose child is still live. If every capable worker is busy, the step defers; it does not
  fail on the first tick. Work-slot accounting remains separate: a waiting candidate is not a work
  unit until it is dispatched.
* **Capable but offline workers defer too.** When every worker that declares the step's `requires`
  is offline and the step does not pin one, the step defers exactly like all-busy, bounded by the
  same defer budget. This is what lets an elastic pool start workers on demand: a queued step stays
  runnable while the pool scales a worker in. At expiry the attempt settles failed with
  `no_candidate` and detail `all_offline`. A step that no known worker can satisfy still fails
  `no_candidate` immediately, and `pin` naming an offline worker with `allow_offline` false is still
  an instant `no_candidate`. With `allow_offline: true` the offline worker is admitted as the
  last-ranked candidate and the dispatch proceeds.
* **The defer budget is anchored to durable facts, not to process memory.** defer_started(step) is the
  later of the run input's timestamp and the latest dependency verdict's timestamp; for a retry it is
  the later of that and the retry's backoff due time. next_due_ms = defer_started + defer_budget_ms,
  computed from the stream. A takeover derives the same anchor, so a crash cannot reset the budget,
  and no event is written merely because a step is waiting.
* **defer_budget_ms bounds the wait.** At expiry, the attempt settles failed with no_candidate and
  detail all_busy or all_offline; a retry, if budget remains, selects again. The run fails only when
  the step is terminal. A plan that wants a longer wait raises the budget; a plan that wants an
  instant refusal sets it to 0.
* **A known owner defers; a lost admission race fails.** After placement and before committing its
  dispatch record, the conductor asks the binding authority whether another session already owns
  the chosen worker. If so, the step defers like all-busy, bounded by the same defer budget, and
  writes no dispatch record. If the worker becomes owned between that read and admission, the
  spawner refuses binding_conflict and the attempt is settled failed with that check; a retry
  selects again, preferring untried workers. The refused worker is not blacklisted forever; it
  may be free on the next attempt.
* **A pin is a hard constraint.** pin_unknown and pin_ineligible are instant no_candidate, never a
  defer. A pin that names an offline worker with allow_offline false is also instant no_candidate.
* **A plan cannot select on health it cannot see.** The catalog's state is advisory; a worker that
  dies after selection is discovered by the child's timeout, not by re-selection. Placement is
  immutable once the dispatch record is committed (J3).

### 9.5 One worker per live binding

One worker has at most one live bound worker session. That exclusivity is session-level: a second
spawn for the same worker is refused at admission, regardless of which conductor, CLI or trigger
asked. Placement's live-binding exclusion is an optimisation and an observability surface, never
the authority. A conductor re-reads the binding authority before committing its dispatch record,
so a worker already owned by another session is a deferral, not a failed attempt. Only when two
conductors both pass that read before either admits can both commit a dispatch record; the first
spawn wins, the second is refused binding_conflict, and the second attempt settles failed. There
is never a second binding.

## 10. Effects and the retry gate

### 10.1 Declaration

Every step declares effect: read or write. read means repeating the work cannot change the world;
write means it can. deliver is always write. idempotent: true means repeating the write is harmless
and the retry gate may treat it like a read.

The declaration is a statement by the plan author, not a runtime proof. The conductor enforces the
consequences: it refuses to retry a non-idempotent write whose effect may have landed.

### 10.2 The gate

The gate is evaluated before a retry and before settling needs_operator. It reads only the attempt's
committed facts:

| Effect | Facts before the end | Retry? | Otherwise |
|---|---|---|---|
| read | any | yes, if budget and deadline | failed/interrupted/timed_out stays as observed |
| write, idempotent: true | any | yes, if budget and deadline | - |
| write, non-idempotent | no tool/call in the attempt | yes, if budget and deadline | - |
| write, non-idempotent | a tool/call, no result/receipt | no | needs_operator |
| write, non-idempotent | a result that reports success | no; the attempt may be succeeded if checks pass | - |
| write, non-idempotent | a result that reports an error | no | needs_operator (partial effect cannot be ruled out) |
| deliver | a receipt for this attempt's call_id | no; succeeded only if the section 13.4 receipt check passes | - |
| deliver | an intent, no receipt, and no result that reports not_started | no | needs_operator |
| deliver | not_started | yes, if budget | failed |

"No result yet" counts as may-have-landed because a durable command row can outlive the session that
issued it. The conductor never assumes that a missing result means no effect. That is the whole point
of the gate.

### 10.3 needs_operator

needs_operator is an outcome, not a retry. It means the runtime cannot decide whether the effect
landed. The step verdict is failed with `effect_gate` naming the evidence. The conductor does not
write a run verdict: the run drain ends `failed` as a resumable end, status reads as
`interrupted`, and no alert is raised because there is no run verdict.

Only a trusted operator may make an explicit, audited one-shot assumption that the prior effect did
not land:

~~~text
kian-ext-host job resume <run-id> --step <id> --assume-no-effect --reason <text> [--requested-by <id>]
~~~

The command admits the reserved row
`{"kian":{"type":"control","action":"effect-assumption", ...}}` under
`effect-assumption:<run-session>:<step>:<prior-attempt>`. The child drain consumes it into the
existing `control/confirm` event kind with action `effect-assumption`. Its exact payload is `run`,
`step`, `prior_attempt`, `assumed:"no_effect"`, `reason`, `requested_at_ms` and `requested_by` when the
operator supplies an id; `run` is the run session id, never the slot-bearing run id.
A Router, model, job step, public RPC, webhook, alert or channel message cannot submit it.

Acceptance recomputes all eligibility from committed facts: a valid frozen marker, no run verdict,
the latest step verdict is needs_operator from `effect_gate`, no later attempt, no consumed cancel,
an unexpired run deadline, `effect:write` and `idempotent:false`. An unresolved publish or delivery
intent also qualifies only when no committed negative result proves the external effect never
started. Awaiting input, budget, schema failure, ordinary tool failure and settled runs do not
qualify.

The first accepted assumption authorizes exactly one continuation attempt numbered
`prior_attempt + 1`. It is not a plan
mutation, does not refund retries, and is not a second resume lane. Its timeout remains the frozen
`timeout_ms`; a later timeout or deadline fails that final attempt honestly. Repeating the request
or requesting a different assumption for the same unresolved attempt converges on the inbox key or
refuses `already_resumed`. The continuation's normal verdict is followed by one run verdict; if it
again settles needs_operator, the run fails with reason `effect_unknown`. Cancellation remains the
only terminal action available while the hold or continuation is outstanding. A run with a
committed legacy run verdict is settled and refuses resume with `already_settled`
([ADR-087](decisions/ADR-087-resuming-an-unknown-effect.md)).

Cancel, resume and final settlement follow normal committed stream order. A consumed cancel before
acceptance wins. An accepted assumption followed by cancel cuts off the continuation and closes the
run cancelled. Once a run verdict exists, later cancel and resume are no-ops or refusals; neither
rewrites the verdict.

### 10.4 The ledger

The effect gate is not a separate store. It is a check on the step verdict:

~~~text
{ check: "effect_gate", passed: <retry was legal or the attempt was not retried>,
  detail: "read" | "idempotent" | "no tool/call" | "tool/call observed" | "receipt" |
          "the child stream is unreadable at cutoff" }
~~~

The verdict is the audit record. An operator can read the step's tool/call and tool/result facts and
reproduce the decision without trusting the conductor's memory.

## 11. Evidence and verdicts

### 11.1 The verdict facts

A verdict is an evidence/verdict event on the run stream. Its base shape is gate, passed, checks and
attempt. It carries an additive job key.

**Step verdict**, one per settled attempt:

~~~json
{
  "gate": "step:compose",
  "passed": true,
  "attempt": 1,
  "checks": [
    {"check": "final_message_present", "passed": true},
    {"check": "artifact_within_cap", "name": "digest", "passed": true}
  ],
  "job": {
    "run": "digest@2026-11-23T09:00:00+08:00",
    "step": "compose",
    "attempt": 1,
    "outcome": "succeeded"
  }
}
~~~

**Run verdict**, exactly one per settled run:

~~~json
{
  "gate": "run",
  "passed": true,
  "attempt": 0,
  "checks": [],
  "job": {
    "run": "digest@2026-11-23T09:00:00+08:00",
    "outcome": "succeeded",
    "plan_digest": "sha256:9f2c...",
    "steps": [
      {"step": "gather", "outcome": "succeeded"},
      {"step": "compose", "outcome": "succeeded"},
      {"step": "deliver", "outcome": "succeeded"}
    ]
  }
}
~~~

Rules:

* passed is true only for succeeded. unverified, failed and cancelled are passed: false.
* A step gate's attempt is the attempt number; a run gate's attempt is 0.
* A step verdict's job key names the outcome, so a reader does not have to re-derive it from child
  events. The outcome must agree with the checks and the child's end; a mismatch is a corrupt
  record, not a second interpretation.
* The run verdict's steps array lists every step's final state, including skipped steps. A step
  that was never attempted because the run halted, reached its deadline, was cancelled, or failed
  before dispatch is recorded as skipped with no attempt. That skip is a bookkeeping final state,
  not a second cause, and it does not supply the dependency_failed reason; dependency_failed means a
  required step was skipped because a dependency did not succeed.
* The run verdict is committed before the end. It is never carried on session/ended.
* First committed verdict at a (gate, attempt) key wins. A later verdict with the same key is
  ignored; a verdict for a later attempt is the retry's own fact and does not rewrite the earlier
  one (J12).

### 11.2 Checks

Plan checks are pure predicates over the attempt's own committed events. The set is closed; a plan
cannot invent a predicate. Conductor-added checks record a decision the conductor made from committed
facts, including the absence of a child; a plan cannot declare them.

| Check | Parameters | Meaning |
|---|---|---|
| final_message_present | - | The child has a final assistant message with non-empty text and no tool calls. This remains the presence check when output_schema is also declared. |
| tool_result_since_last_user_input | - | At least one tool/result event after the child's last user input. |
| no_error_tool_result_tail | k, 1..10 | The last k tool/result events contain no error. |
| min_tool_results | n, 1..100 | At least n tool/result events in the attempt. |
| artifact_within_cap | name | The named artifact exists, its bytes are at most produces.max_bytes, and its sha256 matches. A binary artifact also requires the unique selected producer receipt, readable blob, matching size/media type and content digest. |
| delivery_receipt | channel, target | A channel/delivered receipt for this attempt's call_id, this channel and this target exists, with no later error tool/result for the same call_id. |
| publish_ok | - | The child of this attempt called the publish tool exactly once, with no arguments, and has a tool/result receipt that is ok: true with a 40-hex commit, the derived branch selfdev/<run_session>, and, when the gate is configured, gate.exit_code 0. An intent without a receipt is a failed check that settles needs_operator, never a pass. |
| report_matches_schema | - | The child's non-empty final assistant text is one JSON value that validates against the frozen step's `output_schema`. It never carries or overrides a schema. |
| no_candidate | - | Conductor-added, not declarable. Placement produced no dispatchable candidate; detail is no_capable, all_offline, pin_unknown, pin_ineligible, or all_busy after the defer budget. |
| binding_conflict | - | Conductor-added, not declarable. Spawn admission refused because the worker already has a live binding; no child exists. |
| timeout | - | Conductor-added, not declarable. The parent conductor cut off the attempt at `timeout_ms` or the run deadline and names the evidence used to settle it. |
| cancelled | - | Conductor-added, not declarable. The attempt was settled cut-off by run cancellation; a terminal child-cancel intent is then admitted to the child inbox. |
| artifact_unavailable | - | Conductor-added, not declarable. A required input artifact is missing, over cap or unreadable; the step does not consume a substitute. |
| artifact_digest_mismatch | - | Conductor-added, not declarable. A readable artifact's bytes do not match the ref's sha256; the stream is corrupt and the step fails rather than consuming altered bytes. |
| delivery_key_unsupported | - | Conductor-added, not declarable. A keyed job delivery was refused before any intent or send because the concrete channel adapter does not support logical idempotency. |
| delivery_media_unsupported | - | Conductor-added, not declarable. A binary job delivery was refused before any intent or send because the concrete channel adapter does not declare support for the artifact's media class. |
| dependency_failed | - | Conductor-added, not declarable. An exact cross-run dependency could not satisfy its closed success set before the defer bound; detail is run_not_found, run_unreadable, run_failed, step_failed, unverified_not_accepted, run_identity_conflict or dependency_cycle. |
| effect_gate | - | Conductor-added, not declarable. Records the retry decision: passed when no retry was attempted or a retry was legal, failed when the attempt is needs_operator. Detail names the evidence. |

A check that cannot be evaluated (for example, artifact_within_cap when no artifact was produced)
is a failure, not an abstention. The one exception is an explicit verify: [] accepted by
accept_unverified, which produces no checks at all and therefore cannot pass.

### 11.3 Step outcomes

A step is either skipped (no attempt) or settled with exactly one outcome. The attempt outcomes are
total and disjoint; skipped is a step state, not an attempt outcome:

| Outcome | Condition |
|---|---|
| succeeded | The child completed (agent) or a receipt for this attempt is committed (deliver), and every check, including the section 13.4 receipt check, passed. |
| unverified | The step is in accept_unverified with verify: [], and the child completed. There is no evidence; this is a first-class non-success. |
| invalid_output | A mandatory `report_matches_schema` check fails because the final output is missing, is not one JSON value, or violates the schema. |
| timed_out | The parent conductor observes timeout_ms or the run deadline with no terminal child fact, and the attempt is read or its write has no committed effect fact. A write with a tool/call, receipt or other observable effect fact is needs_operator instead. |
| interrupted | The child ended interrupted or was cut off by cancellation. A write with a tool/call, receipt or other observable effect fact is needs_operator instead. |
| needs_operator | The effect gate cannot prove whether the effect landed. |
| failed | The child ended failed or released other than completed; a check failed; an artifact exceeded its cap; an input was unavailable; a dispatch was refused; or no evidence exists and the step is not in accept_unverified. |
| skipped (step state) | A dependency did not succeed and the step was not attempted. There is no attempt verdict. |

Precedence when more than one condition applies: needs_operator (effect unknown) > invalid_output >
timed_out > interrupted > failed > unverified > succeeded. A child that ends interrupted never has
its attempt outcome rewritten as failed; a write with a tool/call is needs_operator, not failed.

A step with verify: [] and accept_unverified that ends failed is failed, not unverified: unverified
requires the child completed.

### 11.4 Run outcomes

A run is settled with exactly one outcome. The outcomes are total over settled runs:

| Outcome | Condition |
|---|---|
| succeeded | Every required step succeeded; no step is unverified or needs_operator. An optional step may be failed, invalid_output, timed_out, interrupted or skipped; that does not change the run outcome. |
| unverified | Every required step is succeeded or unverified; at least one step is unverified; every unverified step is in accept_unverified; no step is needs_operator; no required step is failed, invalid_output, timed_out, interrupted or skipped. Optional steps may have any other outcome except needs_operator. |
| failed | A required step is failed, invalid_output, timed_out, interrupted or skipped; any step is needs_operator; or the run itself failed with child_identity_conflict, deadline_exceeded, invalid_job_input, dependency_failed, effect_unknown or ended_without_outcome. |
| cancelled | A cancel was consumed before the run verdict. Cancel is terminal. |

Rules:

* A required step's interrupted attempt is not relabeled failed. The run fails with reason
  step_interrupted and failed_step naming the step; the attempt's own outcome stays interrupted in
  its step verdict.
* An optional step's non-success does not fail the run, except needs_operator, which is always
  fatal to a successful run. A required step's skip fails the run.
* A run with any unverified step is unverified, never succeeded.
* A run with a needs_operator step has no run verdict while the operator hold is open and reads as
  interrupted. A continuation permits normal settlement; a second needs_operator in that
  continuation settles failed with reason effect_unknown. It is never unverified.
* The run verdict's passed flag is true only for succeeded.

The run verdict's reason, when present, is one of: child_identity_conflict, step_failed,
step_interrupted, step_timed_out, step_invalid_output, dependency_failed,
deadline_exceeded, invalid_job_input, effect_unknown, ended_without_outcome, cancelled.
A step's no_candidate, all_busy, effect_unknown or artifact failure is named by failed_step and the
step verdict's checks; it is not a separate run reason. When more than one applies, effect_unknown
wins, then child_identity_conflict, then deadline_exceeded, then invalid_job_input, then the first
step failure in declaration order.
* The lattice is total: every settled run has exactly one of these four outcomes. A run whose
  session ends interrupted without a run verdict is not settled; it is resumable and its status is
  interrupted.

### 11.5 First final

The first step verdict for an attempt and the first run verdict for a run are final. A re-driven
conductor that sees them does not append a second. A second verdict with the same (gate, attempt)
key is a no-op and is not counted; a verdict for a later attempt is a new attempt's fact. This is what makes a crash after the verdict and before the end safe: the verdict is
the truth, and the end is a lifecycle detail.

### 11.6 Defaults

If a step does not declare verify, the default is:

* agent: final_message_present, plus artifact_within_cap for every produces, plus the mandatory
  parameterless report_matches_schema when output_schema is present;
* deliver: delivery_receipt for the step's channel and target.

A publish step is an agent step that declares publish_ok explicitly (V33); it has no implicit
default, because a publish without a receipt is not a publish.

A step may set verify: [] only when it is listed in limits.accept_unverified, and only when it is
an agent step. A deliver step can never have verify: []: a delivery without a receipt is not a
delivery. A step with verify: [] is unverified when its child completes and failed when it does not.

## 12. Artifacts

### 12.1 The reference

A text artifact is:

~~~json
{
  "name": "digest",
  "media": "text",
  "bytes": 8123,
  "sha256": "sha256:77de...",
  "ref": {"session": "<producer session id>", "seq": 42},
  "producer": {"run": "digest@...", "step": "compose", "attempt": 1}
}
~~~

The ref points at committed event bytes. The artifact is not copied into a new table and has no TTL.
A reader that has the event stream can replay the exact bytes forever.

A binary artifact replaces `ref` with an event-carried blob reference:

~~~json
{
  "name": "report",
  "media": "binary",
  "bytes": 8192,
  "sha256": "sha256:77de...",
  "blob": {"artifact":{"id":"77de...","size":8192,"media_type":"application/pdf"}},
  "producer": {"run": "digest@...", "step": "compose", "attempt": 1}
}
~~~

The blob is a disposable content-addressed cache, not a second store of record. There is no
per-blob TTL, reference count, pin manifest or job-specific retention clock. The configured global
artifact GC owns retention. Losing a blob makes the artifact unavailable; the committed producer
receipt and artifact identity remain auditable.

### 12.2 The producer

A text artifact is the child's last assistant/message with non-empty text and no tool calls. When
`output_schema` is present, the validator parses a copy of that final text but the artifact still
references its exact UTF-8 bytes, preserving whitespace, key order, escaping and number spelling. A
valid result is committed through the artifact pair before the step verdict; a crash between the
pair and verdict re-validates the same stream prefix to the same check result.

A binary artifact is selected only by the frozen `produces.selector`. On the child stream there
must be exactly one matching successful `tool/call` plus `tool/result` pair whose result output is a
canonical `{"name":<artifact_name>,"artifact":{"id","size","media_type"}}`. Zero matches,
multiple matches, a malformed receipt or a missing call/result counterpart is
`artifact_unavailable`. The conductor verifies the blob's size, media type and sha256 before
committing the job artifact.

A deliver step produces nothing. A step that declares produces but never produces a final message
fails its artifact check; it does not invent an empty artifact or substitute another tool result.

### 12.3 The artifact pair and its repair

The conductor commits the artifact on the run stream as an ordinary tool/call plus tool/result pair:

~~~text
tool/call   call_id = job:artifact:<step>:<attempt>
            tool = job.artifact
            args = {artifact: <artifact ref>}
tool/result call_id = job:artifact:<step>:<attempt>
            ok = true
            artifact = <artifact ref>
~~~

Rules:

* The pair is committed before the step verdict, so artifact_within_cap can read it.
* The pair is idempotent by call_id. If the call exists and the result exists, the conductor
  re-verifies the text bytes or binary blob. A text digest mismatch fails the step with
  artifact_digest_mismatch; an unreadable or missing binary blob fails with artifact_unavailable.
* If the call exists and the result is missing (crash between appends), the conductor appends the
  missing result. It does not append a second call.
* If the result exists and the call is missing, the conductor appends the missing call with
  `args = {artifact: <artifact ref>, orphan_result: true}`. It never commits a second pair.
* If both are missing, the conductor commits both. It never appends a duplicate pair for the same
  attempt.
* The pair is written by the conductor, not by the child. A child's own tool calls are ordinary
  work and are never treated as artifact declarations.
* The artifact ref is never rendered into a model prompt. A consumer sees inlined text, not a ref
  (J13).

### 12.4 Caps and inlining

* produces.max_bytes is in 1..=262144 (V11). An artifact over the cap fails the attempt with
  artifact_within_cap false. It is never truncated, and a truncated value is never written.
* limits.inline_max_bytes bounds the inline handoff to an **agent** consumer. V23 refuses at load a
  plan whose agent input edge has a producer max_bytes above the cap. The child task message inlines
  the text, so the consumer never needs a ref and J13 holds.
* A **deliver** from_artifact edge is exempt from the inline cap: the conductor reads the bytes by
  ref, verifies the sha256, and sends them. A 256 KiB artifact can be delivered without being
  inlined into a model prompt.
* A binary artifact may feed only a deliver step in this phase. Its channel adapter must declare
  support for the media class: the plan is refused at load when the deployment exposes adapter
  capability, and otherwise the conductor refuses the delivery before its intent or send with
  `delivery_media_unsupported`. The conductor passes the exact verified bytes to the adapter.
  Binary bytes and previews are never rendered into an agent prompt.
* A missing blob after the delivery intent is an unknown delivery effect under the existing gate.
  A missing blob before the intent is `artifact_unavailable` and starts no send.
* Text artifacts have no TTL. Deleting the producer session would break the ref, so retention obeys
  the same rule as the event stream: the bytes are kept as long as the run is readable.

### 12.5 Availability

An input text artifact that is missing, unreadable or over cap is caught by the pre-dispatch input
check and fails the attempt with artifact_unavailable. If its ref is readable but the bytes no
longer match sha256, the attempt fails with artifact_digest_mismatch: that is a corrupt stream, not
an artifact. A binary producer's missing receipt, ambiguous receipt, malformed metadata, missing
blob or unreadable blob is artifact_unavailable; readable bytes with a different digest are
artifact_digest_mismatch. These failures are terminal for the step, do not retry, and never
substitute an empty artifact or another producer.

The structured-output check has three closed refusals: no non-empty final assistant text, text that
is not exactly one JSON value, or a value that fails the schema. Each produces a failed
`report_matches_schema` row and step outcome `invalid_output`; none produces an artifact, coerced
value, prose fallback or copied rejected value. The child keeps the roster's at-most-one correction
turn. The conductor injects no second correction and consults the existing retry budget only after
the child ends.

## 13. Delivery and alerts

### 13.1 Delivery is a conductor action

A deliver step runs in the conductor's own drain. It is not placed, has no worker candidate, no
capability requirement and no child session. The channel adapter is server-side; the conductor
calls it with the frozen target and the shaped content. The adapter's allowlist, echo guard,
splitting and truncation policy are part of the send, not part of the plan.

Every job delivery carries a stable logical `delivery_key`, derived once as
`job:deliver:<run-session>:<step>` and excluding the attempt number. The channel seam's additive
`ChannelDelivery.delivery_key` is optional, non-empty and at most 256 UTF-8 bytes; unkeyed legacy
deliveries omit it byte-identically. An adapter advertises
`supports_delivery_idempotency() -> bool`, default false. A keyed job delivery to a non-capable
adapter is refused before the delivery intent and before `send`. A capable adapter must collapse a
repeated key for its declared horizon and return the original outcome. For multipart sends it
derives each part key from exactly `(logical key, part index, part count)` with a length-framed,
domain-separated SHA-256 encoding
([ADR-089](decisions/ADR-089-channel-delivery-idempotency.md)).

### 13.2 The sequence

See section 8.4 for the dispatch sequence. The delivery-specific rules are:

* The content is either literal text or one artifact, read by reference and digest-verified.
* Shaping happens before the intent is appended. The same frozen target and policy produce the same
  shaped bytes on a re-drive.
* The intent is a tool/call with call_id job:deliver:<step>:<attempt>, tool job.deliver. It records
  the exact shaped `channel`, `target`, `content`, `delivery_key`, content sha256 and, for binary
  content, the exact verified `attachment {media_type, size, sha256, base64}` before the adapter is
  called. A crash after the intent and before the receipt is an unknown effect, not a safe retry.
* A job retry or accepted effect-assumption continuation copies the committed intent bytes and
  changes only the attempt-scoped call id. It does not re-read the source artifact, re-shape
  content, re-resolve the target or recompute the key. If the copied bytes fail their recorded
  digest, the attempt fails.
* A successful send produces one channel/delivered receipt with call_id, attempt, channel, target,
  policy, words, parts_sent and parts_total. The receipt is committed before the ok result.
* A failed send produces a tool/result with ok: false and a disposition. It does not produce a
  receipt.
* The ok result is a convenience. The receipt is the commit point; a reader that finds a receipt and
  no result treats the delivery as successful and repairs the result.

### 13.3 Dispositions

| Adapter disposition | Durable facts | Attempt outcome | Retry |
|---|---|---|---|
| delivered | receipt, then ok result | succeeded (if the receipt check passes) | no |
| delivery_key_unsupported | no intent, no send | failed | no; static adapter capability |
| delivery_media_unsupported | no intent, no send | failed | no; static adapter capability |
| not_started | error result | failed | yes, if budget; the send did not start |
| unavailable | error result | failed | yes, if budget |
| delivery_failed | error result | failed; needs_operator if the adapter says a part may have landed | yes, only if budget and no part may have landed |
| may_have_completed | error result | needs_operator | never automatic |
| in_flight | error result | needs_operator | never automatic |
| receipt append failed | intent, no receipt, no ok result | needs_operator | never automatic; the send may have landed |
| result append failed after receipt | receipt, no result | succeeded after repair | no; the receipt is the commit |

A receipt append failure is not a delivery failure. The conductor must not append an ok result and
must not claim success; it records needs_operator, because the adapter may have sent the message and
the runtime failed to record it.

### 13.4 The receipt check

delivery_receipt passes iff all hold:

1. a channel/delivered receipt exists on the run stream;
2. its call_id equals the step's attempt call_id;
3. its channel and target equal the frozen step's channel and target;
4. its attempt equals the step attempt;
5. no tool/result for the same call_id after the receipt has ok: false;
6. for a multi-part send, parts_sent equals parts_total; a partial receipt does not pass.

A receipt for a different target, a different call_id or a different attempt is not evidence for
this step. A transport ok without a receipt is not evidence. A receipt followed by an error result
is not evidence of success.

### 13.5 Crash repair

* Crash after the intent, before the adapter returns: intent with no receipt. The attempt is
  needs_operator; no automatic retry. The intent, logical key, shaped bytes and target are frozen.
* Crash after the adapter returns, before the receipt: same as above. The runtime cannot know
  whether the message landed. An accepted operator continuation presents the same logical key.
* Crash after the receipt, before the ok result: the next tick sees the receipt for the call_id. If
  no later error result exists, it appends an ok result and settles succeeded. The receipt is the
  commit; the result is repaired.
* Crash after the ok result, before the step verdict: the next tick sees the receipt and result and
  settles succeeded. No second send.
* Crash after the step verdict: first verdict is final; the run continues.

A capable adapter's duplicate observation may appear in result detail, but the receipt is still the
evidence. The adapter owns part-level dedupe because only it owns the split boundary and external
idempotency horizon. The guarantee ends if the adapter loses its key record or the external system
ignores the key.

### 13.6 Alerts

An alert is a synthetic job with one deliver step. It is not declared in jobs.jobs; the runtime
constructs it from an alert declaration:

~~~yaml
alerts:
  - id: digest-failed
    on_failure_of: digest
    channel: wechat
    target: {user_id: "oUSER@im.wechat"}
~~~

One failed run produces exactly one alert run:

~~~text
alert_job   = "alert." + alert.id
alert_slot  = "alert:" + failed_run_id
alert_run   = alert_job + "@" + alert_slot
alert_key   = "kian:alert:" + failed_run_id
~~~

The alert run's first input carries a job marker with a one-step deliver plan. Its trigger is alert;
alert is a synthetic trigger, never a configured one. A marker is accepted as an alert only when all
hold: job_id starts alert., slot starts alert:, the suffix of slot is a run id whose run verdict is
committed failed, and the frozen plan is the alert plan for that declaration. Otherwise admission is
refused invalid_job_input. The marker is validated, not cryptographically authenticated; admission
itself is a trusted local control path. Its channel must differ from every deliver channel of the
failed job (V12). Its content is a short human-readable failure report: job, run, failed step,
reason and a pointer to the run. It is not a retry and it does not carry the failed run's artifacts.
Its delivery key uses the same `job:deliver:<run-session>:<step>` derivation from the synthetic alert
run and step, so a redelivery of one alert remains one logical message.

Admission:

* after the failing conductor commits the run verdict, it admits the alert input under alert_key;
* if the conductor dies before admitting it, the settlement sweep admits the same input under the
  same key from the run verdict;
* the key makes the two paths idempotent: the first admitted row wins, the second is a duplicate and
  is ignored.

Alert declarations are resolved from the current superagent.jobs configuration when the alert is admitted,
not from the frozen run plan. Disabling or deleting an alert before admission stops it; an alert
run already admitted is unaffected. This is the one deliberate exception to freezing the job's
declarations: the kill switch must be able to stop new alerts without changing the source run's
frozen plan.

Guarantee: every run that commits a failed run verdict and has an enabled alert declaration when
the alert is admitted gets exactly one alert run, admitted by the conductor or by the sweep. A run that ends without a run verdict has no
evidence of failure and gets no alert; the sweep may settle it failed ended_without_outcome for its
own bookkeeping, but it does not invent an alert. A cancelled or unverified run does not alert. An
alert run that fails does not produce another alert; an alert synthetic job has no alert declaration
and no trigger, and V20 refuses an alert whose on_failure_of names an alert job. An alert whose
channel is down fails as an ordinary deliver run; the source run's outcome is unchanged.

### 13.7 Kill switch

A trigger or alert with enabled: false is validated and listed but never fires. Disabling a job's
only trigger stops new runs; in-flight runs continue from their frozen plans and may still alert.
Disabling an alert stops new alerts; already-admitted alert runs finish.

## 14. Event and metric surface

### 14.1 Additive event keys

The run and its children use existing event kinds. The new facts are additive keys, omitted when
unset:

| # | Fact | Where | Shape |
|---|---|---|---|
| A1 | input/admitted.job | the run's first input | {run_id, job_id, slot, trigger, trigger_ref?, plan_source, plan_author, plan_digest, plan:{steps,limits}}; trigger is `cron\|manual\|alert\|parent\|event`; trigger_ref carries the trigger id, source and canonical occurrence plus ancestry |
| A2 | thread/started.job | the run stream, for an agent attempt | {run, step, attempt, step_digest, effect, candidates, rationale}; the top-level thread/started worker is the execution site |
| A3 | evidence/verdict.job | the run stream, at a step or run gate | step: {run, step, attempt, outcome}; run: {run, outcome, plan_digest, steps, failed_step?, reason?} |
| A4 | channel/delivered | the run stream, on a delivery receipt | call_id and attempt added to the existing receipt fields; the matching job.deliver tool/call carries delivery_key and the exact shaped content |
| A5 | control/confirm.action | the run stream when an operator resumes an unknown effect | additive action value `effect-assumption` with the exact §10.3 payload; ordinary confirmation action is unchanged |
| A6 | control/interrupt | a child stream consuming a terminal parent cancel | additive `terminal:true` and `cause:"job_child_cancel"`; absent terminal means false and cause without terminal is malformed |

A1 is authority for the frozen plan. plan_source and plan_author are optional audit provenance,
omitted in older rows and read as config/operator when absent; they never override plan or plan_digest.
Parent and event occurrences are additive `trigger` values plus `trigger_ref`; they are not new event
kinds. A2 is the dispatch record; it is written only for agent steps. A3 is the only outcome record.
A4 correlates a receipt with the attempt that produced it and carries the logical retry identity in
the committed intent. A5 and A6 are additive actions/keys on existing control kinds.

No session/ended job key is written. No job status column is written. No run table is written.

### 14.2 No new kind, table or crate

This contract introduces:

* no new event kind: A1-A6 are additive keys, values or actions on existing kinds;
* no new authoritative table: the run index (section 15.2) is a rebuildable read projection, not
  truth;
* no new crate: the conductor is a driver decorator in the existing bundle.

The additive status surfaces `GET /jobs/{run}`, JSON-RPC `job_status` and the one-snapshot
`GET /jobs/{run}/events` stream serve the same RunView. Their wire shapes are owned by
[API-CONTRACT](API-CONTRACT.md); this contract owns the view. No environment variable is added.
Status also adds the resume command and the job CLI verb group.

### 14.3 Metrics

| Metric | Labels | Increment |
|---|---|---|
| job_runs_total | outcome (succeeded, unverified, failed, cancelled) | once when a run verdict is committed |
| job_step_attempts_total | action (agent, deliver), outcome | once when a step verdict is committed |

Metrics are observability, not truth. They carry no job id or run id label, so cardinality is
bounded. A projection rebuild recomputes them from verdicts; it does not replay increments. A
dropped metric loses no fact.

## 15. Status and the CLI

### 15.1 The projection

Status is a pure fold over the run stream, plus an optional read-only runtime input for liveness
and `next_due_ms`. It is never a row. A stream-only fold cannot distinguish a live drain from a dead
unended claim, and it cannot derive an all-busy `next_due_ms` without the runtime catalog and
binding observation. The status surface therefore accepts that read-only input; runtime input is
observability, never execution authority.

RunView:

| Field | Meaning |
|---|---|
| run_id, job_id, slot | identity |
| status | pending, running, interrupted, succeeded, unverified, failed, cancelled |
| outcome | the run verdict's outcome, absent while unsettled |
| reason | the run verdict's reason, if any; the transient cancellation_pending note while a consumed cancel has no verdict |
| started_ms, ended_ms | first input timestamp, end timestamp if ended |
| plan_digest | the frozen plan digest |
| plan_source, plan_author | audit provenance from A1; absent when the row predates the field |
| status_basis | `runtime` when the read-only runtime input was supplied, else `stream_only` |
| cost | the run-scoped estimate object below |
| steps | StepView[] |

StepView:

| Field | Meaning |
|---|---|
| id, action | identity |
| state | pending, ready, dispatched, settled, skipped |
| attempts | AttemptView[] |
| next_due_ms | retry backoff or the section 9.4 defer budget, if waiting |
| gate, checks | the latest settled attempt's verdict, if any |
| cost | the sum over this step's attempts |

AttemptView:

| Field | Meaning |
|---|---|
| attempt | attempt number |
| worker | exec_worker, absent for deliver |
| started_ms, ended_ms | first dispatch event for agent, delivery intent tool/call for deliver; absent when the attempt settled before writing either; ended_ms is the step verdict event |
| outcome | the step outcome |
| gate, checks | the verdict's gate and check results |
| cost | the estimate for this attempt |

RunView, StepView and AttemptView carry the same additive cost object:

~~~text
cost := {
  basis: "estimate",
  state: "open" | "settled",
  as_of_ms: <u64>,
  tokens: {input_tokens, output_tokens, cache_read_input_tokens, cache_miss_input_tokens,
           cache_creation_input_tokens},
  requests: {total, with_usage, usage_unknown, unpriced, priced},
  coverage: {usage: "complete"|"partial"|"unknown", pricing: "complete"|"partial"|"unavailable"},
  priced_subtotal_micros: <u64>,
  estimated_cost_micros: <u64>|null,
  currency: <str>|null,
  price_book_available: <bool>
}
~~~

The projection starts from committed `thread/started.job` dispatch records, follows only those child
sessions, and reads committed `turn/end.usage`, the `step/request`/`slot/fallback` attribution and
the attempt's first committed step verdict. Usage at or before that verdict belongs to the attempt;
later abandoned-child usage does not. An open attempt includes currently committed usage and may
grow. Failed, timed-out, interrupted and needs_operator attempts with child usage remain included.
A step sums its attempts; a run sums its steps, with skipped steps contributing zero. Deliver and
retired conductor-only actions have no model turn and contribute zero. Agent-backed publish work is
ordinary agent usage.

Known token components are positive measurements. Missing usage increments `usage_unknown`, known
usage without a price increments `unpriced`, and neither contributes an invented zero-valued cost.
`estimated_cost_micros` is non-null only when every included request has known usage and a matching
price; otherwise the priced subtotal remains visible but is never labelled total. Pricing applies
the currently loaded book to the request's committed timestamp and the provider/model that actually
served the turn, including a fallback. Re-rendering under a changed book intentionally changes the
estimate. An unreadable child stream makes its usage unknown. No price or cost is written to an
event or a job/step/run metrics label. A malformed usage object marks only its unavailable fields
unknown. An absent price book leaves known tokens visible with no total; invalid pricing
configuration is a fail-closed CLI error rather than a zero estimate
([ADR-093](decisions/ADR-093-job-scoped-cost-accounting.md)).

Derivation rules:

* a run verdict, if present, is the outcome. Status follows it: succeeded -> succeeded,
  unverified -> unverified, failed -> failed, cancelled -> cancelled.
* without a run verdict: a terminal end -> failed with ended_without_outcome; a live drain observed
  through runtime input -> running; a parked run with no in-flight attempt -> running; a resumable
  interrupted end -> interrupted; no drain and no end -> pending. A consumed cancel row without a
  verdict is running with a cancellation_pending reason; it settles only through the run verdict.
  A latest needs_operator step verdict with no run verdict is the operator hold and reads as
  interrupted.
* without runtime input, an unended `drain/claimed` may be live or dead. It maps to `running` as a
  stream-only approximation with `status_basis:"stream_only"`; status must not present that as
  evidence of a live drain. Event age or timestamps are never used to guess liveness or death.
* `next_due_ms` derived from retry backoff remains available stream-only. The all-busy deferral
  bound requires runtime catalog/binding observation; without runtime input that value is omitted
  rather than guessed from event timestamps.
* a step verdict is the step's settled outcome. Without one, a dispatch record means dispatched; a
  deferral means ready with next_due_ms; a dependency skip, or an unattempted step of a run whose
  verdict is already committed, means skipped.
* status never infers success from session/ended.completed. It reads the verdict first (J18).

### 15.2 The run index

kian-ext-host job list and kian-ext-host job status <job> need to find runs by job. The serving layer keeps a
**rebuildable read index** keyed by job_id and run_id, derived from the A1 keys on admitted inputs.
The index stores run_id, job_id, slot, started_ms and the current status; it is a cache, not truth.

* losing the index loses only list/status convenience; a cold read scans the store's admitted rows
  and rebuilds it;
* the index is never consulted for execution, placement or settlement;
* the index is not a table of record and has no schema migration;
* a run whose A1 key is present but whose index row is stale is corrected by the run verdict on the
  next read.

A manual run is enumerable because its A1 key carries the manual slot. Alert, parent and event runs
are enumerable from their A1 trigger and deterministic slots. There is no hidden run registry.

### 15.3 CLI

~~~text
kian-ext-host job list [--config PATH] [--json]
kian-ext-host job status <run-id | job-id> [--json]
kian-ext-host job run <job-id> [--slot TOKEN] [--plan FILE] [--config PATH]
kian-ext-host job resume <run-id> --step <id> --assume-no-effect --reason <text> [--requested-by <id>]
kian-ext-host job cancel <run-id> [--config PATH]
~~~

* list prints declared jobs and triggers, plus the last run per job from the index. A job with no
  run prints no last run, not a fabricated success.
* status <run-id> derives directly from the run stream. status <job-id> resolves the job's most
  recent run from the index; no run prints no_runs.
* run admits a manual run with slot manual:<26-character ULID>, or the explicit --slot token. With
  `--plan FILE`, exactly one document supplies `{id, limits, steps}` and its id equals the requested
  job id. The file is parsed once and never consulted after admission. The slot is the idempotency
  key: running the same slot and plan twice returns the existing run; a different frozen identity is
  `run_identity_conflict`.
* resume admits the trusted effect-assumption row exactly as §10.3 defines. An ineligible, settled or
  duplicate continuation reports its closed refusal; it never appends a second attempt.
* cancel admits a control row under kian:job:cancel:<run_id>. A duplicate is a no-op. A cancel for
  an already terminal run reports already_terminal and exits 0. A cancel for an unknown run is an
  error.
* --json emits the RunView/StepView/AttemptView shape above, including cost, with stable field names.

### 15.4 Status serving surfaces

`GET /jobs/{run}`, JSON-RPC `job_status`, and the one-snapshot `GET /jobs/{run}/events` stream use
this same RunView and the version envelope `{"version":V,"view":RunView}`. `V` is the run stream's
last committed seq, or 0 for a durably admitted but not yet promoted run. A status read derives
exactly from events `1..V` plus the durable first input row; it never mixes a newer prefix into the
view. The serving paths use runtime-free `status_basis:"stream_only"` and therefore omit an
all-busy `next_due_ms` rather than guessing liveness. The SSE surface emits one `status` frame and
then `done`; it is not a resumable event tail. Wire details and error codes are owned by
[API-CONTRACT](API-CONTRACT.md).

## 16. Failure and crash semantics

### 16.1 Failure table

| Condition | Durable facts | Outcome |
|---|---|---|
| no capable worker | step verdict failed, check no_candidate, no child | attempt failed; retry if budget, and each retry selects again; run fails only when the step is terminal |
| all capable workers busy | no verdict; status next_due_ms | defer; after defer_budget_ms the attempt fails no_candidate/all_busy; retry if budget; run fails when the step is terminal |
| pin unknown or ineligible | step verdict failed, check no_candidate | attempt failed; retry if budget; no child |
| spawn refuses binding_conflict | dispatch record, step verdict failed, check binding_conflict | attempt failed; retry if budget, preferring untried workers |
| input artifact missing, unreadable or over cap | step verdict failed, check artifact_unavailable, no child | attempt failed; step terminal, no retry |
| input artifact digest mismatch | step verdict failed, check artifact_digest_mismatch, no child | attempt failed; corrupt stream; step terminal, no retry |
| binary producer receipt missing, ambiguous or malformed | step verdict failed, check artifact_unavailable, no job artifact pair | step terminal; no fallback producer |
| binary blob missing or unreadable | step verdict failed, check artifact_unavailable | step terminal before dispatch or delivery intent |
| keyed delivery adapter unsupported | step verdict failed, check delivery_key_unsupported, no intent | step terminal; no external work |
| binary delivery adapter unsupported | step verdict failed, check delivery_media_unsupported, no intent | step terminal; no external work |
| run identity conflict | none; the trigger refuses the admission | no run; never overwrite another session |
| child identity conflict | run verdict failed, reason invalid_job_input or child_identity_conflict, no child adopted | run failed; no overwrite |
| dispatch record committed, create fails | dispatch record | re-drive next tick; same ids; no duplicate |
| child ends failed | child end, step verdict failed | retry per effect gate and budget |
| child ends completed, checks pass | step verdict passed | succeeded |
| child ends completed, checks fail | step verdict failed | failed; retry only if the effect gate permits (a non-idempotent write with a result may have landed) |
| deadline | attempt verdicts, durable child-cancel intents, run verdict failed deadline_exceeded | run failed only after every outstanding child has a cancel intent or is terminal |
| child ends completed, verify [] accepted | step verdict unverified | unverified |
| child ends interrupted | child end, step verdict interrupted | retry for read/no effect; needs_operator for write with tool/call; run failed step_interrupted if budget exhausted |
| no terminal fact by timeout | attempt verdict, durable child-cancel intent | timed_out for read/no-effect; needs_operator for a write with any effect fact; retry only when the effect gate permits |
| child stream unreadable before timeout | no verdict | status unknown; keep observing; no invented result |
| child stream unreadable at cutoff | attempt verdict needs_operator for a write, timed_out for read; durable child-cancel intent | uncertainty is preserved; a write is never retried automatically |
| deliver not_started | error result | failed; retry if budget |
| deliver may_have_completed or in_flight | error result | needs_operator; never automatic |
| deliver receipt | receipt, ok result | succeeded if the receipt check passes; failed otherwise |
| receipt append fails | intent, no receipt | needs_operator; no success claim |
| exact cross-run dependency pending or unreadable past defer bound | step verdict failed, check dependency_failed, no attempt | terminal for that attempt; no retry |
| conductor crash before verdict | committed facts | takeover re-derives; same ids |
| conductor crash after verdict before end | run verdict | next tick ends once; no second verdict |
| end without run verdict | terminal end | settlement failed ended_without_outcome |
| cancel consumed | attempt verdicts, child-cancel intents, run verdict cancelled, end cancelled | terminal; no further dispatch; writes with effect facts are needs_operator; each outstanding child ends cancelled on consumption |
| cancel after run verdict | none | no-op |
| alert channel down | alert run failed | source run unchanged; no chain |
| plan edited | frozen plan | no effect on the live run |
| job removed | frozen plan | trigger stops; in-flight run finishes |
| clock jumps back | cursor and event timestamps | slots already consumed stay consumed; the deadline is measured from the run input's event timestamp |
| second job-marked input | run verdict failed invalid_job_input | no plan mutation |

### 16.2 Crash windows

| Window | What is durable | Recovery |
|---|---|---|
| W1 after run input admitted, before drain | input row with job key | ordinary wake claims the run |
| W2 after claim, before dispatch | claim + input | takeover derives the same plan and dispatches |
| W3 after dispatch record, before create | thread/started with derived ids | re-drive creates the same child; admit is keyed |
| W4 after create, before admit | child session | admit the task under thread:<child_thread_id> |
| W5 after admit, before wake | task row | wake is advisory; the inbox rebuild re-derives the wake |
| W6 mid-child | child events | observe; settle when terminal or timed out |
| W6a after timeout attempt verdict, before child-cancel intent | attempt verdict | re-drive admits the same child-cancel key; no retry or run settlement first |
| W6b after child-cancel intent, before child end | attempt verdict + control row | child consumes at next safe boundary; parent may retry or settle; late child facts never rewrite the attempt |
| W7 after deliver intent, before send | tool/call | intent with no receipt -> needs_operator |
| W8 after send, before receipt | adapter side effect only | no receipt -> needs_operator; never auto-retry |
| W9 after receipt, before ok result | receipt | repair the ok result; settle succeeded |
| W10 after run verdict, before end | run verdict | next tick ends once with the verdict's outcome |
| W11 after end, before sweep | end + run verdict | sweep reads the verdict; no inference from end |
| W12 after cancel control, before tick | control row | next tick consumes it; cancel wins |
| W13 after cancel verdict, before end | run verdict cancelled | next tick ends cancelled; no resume |
| W14 after some cancel intents, before all intents | prior attempt verdicts + prior intent keys | re-drive admits only missing intents; duplicates converge |
| W15 after effect-assumption row, before consumption | control row | takeover consumes it and derives the same continuation attempt |
| W16 after effect-assumption event, before dispatch | control/confirm event | the accepted assumption authorizes the same derived attempt once |
| W17 after continuation verdict, before run verdict | final step verdict | the conductor writes the one run verdict from that settled outcome |

### 16.3 Properties

* Every write is derived from committed facts, keyed, or fenced. No write depends on process memory
  or on a live tail.
* A child fact that arrives after its attempt settled is never folded back into the run (J12).
* An unknown effect is never retried automatically (J9, section 10).
* No run verdict is committed while an outstanding child lacks a durable terminal-cancel intent or
  a proven terminal state (J17).
* A terminal end without a verdict is failed, never succeeded (J18).
* A cancelled run is terminal in both the job and session senses (J17).

## 17. Footprint, tests, phases, rollback

### 17.1 The ladder

The capability ladder is config, then plugin/bundle, then seam, then core primitive. A job is almost
entirely config and bundle:

| Rung | What a job adds |
|---|---|
| config | the superagent.jobs section, triggers lowered into the existing schedule vector, validation |
| bundle | the conductor decorator, plan/step types, readiness, placement, verdicts, artifacts, delivery, status, CLI |
| seam | bundle-owned child cancellation, channel idempotency and binary artifact ports are landed phase seams; the assembly edge supplies their implementations |
| core primitive | nothing. A job table, a Run entity or a dispatcher daemon would be pre-event state and would contradict J1 |

No core crate gains a job-shaped primitive. The run is a session; the step child is a session;
the verdict is an evidence event; the receipt is a channel event. A landed phase seam extends an
existing surface only: one optional delivery key and one optional exact-byte attachment on
`ChannelDelivery`, one additive terminal flag/cause on the control interrupt payload, and
bundle-owned ports. The only new object is the declarative plan.

### 17.2 Landed phase seams

Landed beyond v1 (v1 is P0+P1 in §17.4):

* structured-output validation and `report_matches_schema` (P2):
  [ADR-086](decisions/ADR-086-structured-output-validation.md), accepted;
* job-status serving: HTTP GET /jobs/<run>, JSON-RPC `job_status` and the one-snapshot SSE status
  stream (P2): [ADR-088](decisions/ADR-088-job-status-serving-surface.md), accepted;
* enforced step timeouts and terminal child cancellation (P3):
  [ADR-091](decisions/ADR-091-enforced-step-timeout-and-child-cancellation.md), accepted;
* per-step and per-run token/cost accounting (P3):
  [ADR-093](decisions/ADR-093-job-scoped-cost-accounting.md), accepted;
* binary artifacts selected by a frozen producer receipt and referenced through the disposable
  content-addressed blob port (P3): [ADR-092](decisions/ADR-092-binary-artifacts.md), accepted;
* one-shot operator resume of a needs_operator hold under an explicit `--assume-no-effect`
  assertion (P2): [ADR-087](decisions/ADR-087-resuming-an-unknown-effect.md), accepted;
* inline and Router-authored plan admission through the shared primitive (P2): the frozen plan remains
  A1 authority and a template is a declared plan with no trigger
  ([ADR-090](decisions/ADR-090-inline-and-router-authored-plan-admission.md), accepted);
* channel idempotency keys for a retry after an unknown send (P2): the keyed send seam, the adapter
  capabilities and the conductor's job-delivery keying path are landed; the conductor shapes one
  delivery and the adapter derives the per-part keys
  ([ADR-089](decisions/ADR-089-channel-delivery-idempotency.md), accepted);
* parent, channel and session triggers observed over committed verdicts, subscription-service
  channel events and a bounded session-event tail, with a durable trigger cursor (P4):
  [ADR-094](decisions/ADR-094-event-and-parent-triggers.md), accepted;
* read-only parallel fan-out under `max_parallel` 1..=32 with exclusive writes and deliveries
  (P4): [ADR-095](decisions/ADR-095-parallel-step-execution.md), accepted;
* exact `(job, slot, step)` cross-run dependencies as a readiness gate only, with a bundle-owned
  read-only lookup, defer-budget settlement and bounded cycle refusal (P4):
  [ADR-096](decisions/ADR-096-cross-run-dependencies.md), accepted.

### 17.3 Test matrix

Tests are organized by what they can prove, not by file. Every acceptance row is observable as a
state -> behavior pair.

| Level | Test | Acceptance |
|---|---|---|
| L1 | plan canonicalization and digest | two key orders produce one digest; defaults are in the digest; a changed default changes it |
| L1 | validation V1-V39 | each rule refuses the whole config or alternate plan admission with a path-qualified reason; V23 refuses an agent input over the inline cap or any binary agent input; V24-V26 refuse oversized plans; V30 refuses a policy whose phase is not implemented; V31 refuses a colliding or malformed alert; V32-V33 refuse invalid publish shapes; V34 enforces structured-output checks; V35 enforces alternate-plan shape; V36 enforces binary selectors; V37 enforces trigger source shapes and cycles; V38 enforces exact run references and cycles; V39 bounds and validates capability preferences |
| L1 | step and run lattices | every settled combination maps to exactly one outcome; interrupted never becomes succeeded; unverified is never succeeded |
| L1 | structured output | schema vocabulary and 8 KiB canonically-sized bound match the roster; one valid JSON value passes; empty, multi-value and schema-miss fail invalid_output; the valid artifact bytes preserve the child's whitespace, key order, escaping and number spelling |
| L1 | effects and resume | an unknown write creates a needs_operator hold with no run verdict; the first eligible assumption authorizes one continuation; duplicate or divergent assumptions converge or refuse; a second unknown effect settles failed effect_unknown |
| L1 | scheduler invariants | max_parallel is 1..=32; read attempts fan out; write and deliver attempts are exclusive; reservations, live abandoned children and deliver intents occupy work slots once; one tick advances each step at most once |
| L1 | cost cutoff | an attempt includes child usage at or before its first verdict and excludes later usage; missing usage is unknown, missing price is unpriced, and a partial estimate has null total |
| L1 | status fold | a run with no verdict and a live drain is running; an end without a verdict is failed ended_without_outcome; a verdict wins over the end reason |
| L1 | run dependencies | exact references freeze in the digest; success excludes an unaccepted unverified run; pending consumes no slot; failure, unreadable-at-bound, identity conflict and cycle map to closed dependency_failed details |
| L1 | trigger identity | parent/channel/session occurrence ids are canonical and stable; dedupe converges; differing source fields for one run identity are refused; a parent/event cycle admits no run |
| L1 | identity | all ids are uuid5-stable; a second derivation produces the same child, task and key |
| L1 | driver boundary | a job-marked stream selects only the conductor; a Router session and a thread child are not claimed; a Router submit creates a run whose only driver is the conductor |
| L2 | dispatch and settlement | a fake child completes; one thread/started before create; one step verdict; no duplicate on re-drive |
| L2 | placement | busy defers with no verdict; after budget it fails no_candidate; a single worker can be retried only after the abandoned child releases, and while it is live the retry defers rather than creating a second binding; a stale busy view yields binding_conflict and a retry |
| L2 | artifacts | text final message becomes a ref with exact bytes and sha256; binary selector yields one event-carried blob ref; missing, ambiguous or malformed receipt is artifact_unavailable; missing blob and digest mismatch cannot become empty bytes or success; crash between pair appends repairs without a duplicate |
| L2 | delivery | receipt then result; keyed retries reuse committed bytes and delivery_key; unsupported capability or unsupported media creates no intent or send; not_started retries; may_have_completed is needs_operator; receipt append failure is not success; crash after receipt repairs |
| L2 | cancel and timeout | attempt verdict precedes durable child-cancel intent, and run settlement follows every intent; a write with an effect fact is needs_operator; child consumption ends cancelled; duplicate cancel is a no-op |
| L2 | status surfaces | HTTP, JSON-RPC and SSE return the same versioned RunView; version 0 uses the pending marker; the status SSE emits one status then done; unknown and malformed run ids are distinct |
| L2 | triggers | parent admission retries after conductor death; channel occurrence dedupe is stable; session cursor advances only after every batch event is evaluated; disabled triggers observe nothing |
| L2 | alerts | a failed run admits one alert under the key; the sweep admits it if the conductor dies; a second admission is a duplicate; no chain |
| L3 | end-to-end digest | a real server, worker and channel: gather -> compose -> deliver; status shows the verdict and the receipt; no duplicate delivery |
| L3 | no available worker | a plan requiring an absent capability fails with no child within the refusal, not a 300 s timeout |
| L3 | deadline | two sequential steps whose first consumes the deadline leave the second undispatched; outstanding attempts settle, each child gets a durable terminal-cancel intent, the run fails deadline_exceeded, and no success is invented |
| L3 | parallel run | independent read steps overlap within max_parallel while writes and deliveries remain exclusive; worker reservations never alias; the verdict fold remains deterministic |
| L3 | cross-run run | a consumer waits for the exact upstream run-step, then dispatches only after the target run verdict satisfies the closed success set; a newer target run changes nothing |
| L3 | rollback | deleting jobs stops triggers; an in-flight run finishes from its frozen plan; older readers ignore the additive keys |

A test that cannot run at L2/L3 is reported as unverified in the delivery report; it is not replaced
by an L1 assertion of the same name.

### 17.4 Phases

| Phase | Scope |
|---|---|
| P0 | the run carrier, one agent step, one deliver step, verdicts, status list/status, one alert |
| P1 | the DAG, artifacts, retries, deadlines, cancel, accept_unverified, the run index |
| P2 | structured-output validation, resume with an explicit assumption, HTTP/SSE status, channel idempotency, inline/Router-authored plan admission |
| P3 | binary artifacts, enforced cancellation and timeouts, cost accounting |
| P4 | event and parent triggers, max_parallel > 1, cross-run dependencies |

v1 is P0 plus P1. A declaration that asks for a later phase's policy refuses load rather than
silently degrading.

### 17.5 Rollback

The change is additive:

* delete the superagent.jobs section; triggers stop, in-flight runs continue from their frozen plans;
* no schema migration is needed; the event stream is unchanged in kind;
* older readers ignore the additive keys; a reader that does not know job sees an ordinary session;
* an operator can list in-flight runs and cancel them; a cancel is terminal;
* a run that was settled keeps its run verdict after the config is removed, because the verdict and
  the frozen plan are in the stream.

The rollback does not delete events. Deleting the run index is safe: it is a cache, and a cold read
rebuilds it.

## 18. Decisions and change protocol

### 18.1 Open questions, answered

| Question | Decision | Why |
|---|---|---|
| Is a capability an enum or an open string? | An open, validated, namespaced string. | An enum needs a recompile per capability and makes a new machine a release event. The grammar is lowercase start, then [a-z0-9._-], at most 64 bytes, at most 16 per worker. Governance is three rules: capabilities are properties of a machine, never of a person or a task; a dotted prefix names the domain; a plan may ship before the worker that satisfies it, with a load-time notice and a dispatch-time no_candidate. |
| Can the runtime verify that a worker honours a capability? | No. | Capability is eligibility, never authority. The runtime verifies effects after the fact, not privileges before. A lying worker fails its checks. |
| What is the artifact retention? | Text artifacts live as long as the event stream; no TTL. Binary artifacts are event-carried digest references to a disposable blob cache with no per-blob TTL; the global artifact GC owns retention. | A ref points into immutable event bytes. The binary events retain identity and lineage even when the cache blob is gone; loss is artifact_unavailable. |
| Timezone and DST? | The trigger clock owns them. The job inherits them by lowering into the schedule vector. A run's deadline is measured from the run input's event timestamp, so a wall-clock jump stretches a deadline instead of expiring a run. | The job contract should not have a second clock. |
| max_concurrent versus max_parallel? | max_concurrent is runs per trigger (schedule policy); max_parallel is the 1..=32 work-slot ceiling in one run. Only read agent attempts overlap; writes and deliveries are exclusive. | They bound different resources; conflating them is the original config bug, while read-only fan-out preserves the write effect boundary. |
| Can a capability forbid privilege escalation? | No. Selection can only choose a worker that already has the privilege. Deliver is not placed, so it cannot be used to escalate. | The selector is not a security boundary. |
| Are secrets allowed in a plan? | No. V18 refuses secret-shaped literals. A step that needs a secret uses the runtime's tool credential, not prompt text. | Plans are persisted and model-visible; a secret in a plan is a leak. |
| What does retries mean? | Extra attempts: total = retries + 1, at most 5, and bounded by the run deadline. | This makes retries: 0 mean "do not retry", which is what an operator expects. |
| Same-day idempotence? | The slot is the idempotency key. A manual run is a different slot. | (job, slot) names at most one run; a double tick, a restart and a catch-up converge. A person asking twice is two requests. |
| What happens to an in-flight run when its job is deleted? | The trigger stops; the run finishes from its frozen plan. | The plan is in the stream; deleting config cannot unmake a committed run. |
| Is the tick configurable? | No. 100 ms floor, 5 s ceiling, adaptive between. | A configurable tick invites a 1 ms busy loop and a 1 h cancellation latency. |
| Does a job need a second scheduler? | No. Cron triggers use the existing schedule vector; parent, channel and session triggers only observe durable facts and admit runs through the shared primitive. | Separate admission coordinators converge on the run inbox key; none drives execution or creates a second run truth. |
| Must every request become a job plan? | No. Only a job run carries a plan; a chat, agent or harness session and a control/observation call do not. A Router may submit a run, but it does not drive it. | A plan is an execution fact for the job path, not the runtime's universal input form. |
| Can a Router drive a job run? | No. It may submit, observe and cancel; the conductor is the only driver. | One run, one driver (J19, J20); a second driver would be a second writer and a second authority. |
| Does a job need a Router? | No. Cron, manual, alert, parent, channel and session triggers can admit runs without a Router process. | The Router is an optional intent plane, not a dependency of the job runtime. |

### 18.2 Change protocol

This document owns job and step-placement semantics. A change follows these rules:

1. **A new requirement is a new value, not a new mechanism.** Add a trigger kind, a step action, a
   capability or a check. Do not add a second scheduler, a second spawn path, a second delivery path
   or a status column.
2. **A new mechanism needs a separate design.** If a requirement cannot be expressed as a value, it
   is a new contract, not an edit. The review must show the failure it prevents, the isolation rule
   it preserves, and the phase it lands in.
3. **The event surface is additive.** Add keys, never rewrite a committed event. A change that makes
   a replay produce different bytes is invalid.
4. **The run verdict stays the only outcome record.** Do not move the outcome onto session/ended, a
   status table or a metrics label.
5. **Cancel stays terminal.** Do not add a resume path to a cancelled run. A resumable run is
   interrupted, not cancelled.
6. **The honesty boundary stays explicit.** A timeout is enforced by a parent verdict plus a durable
   terminal child-cancel intent, never by writing the child stream or claiming physical preemption;
   an unknown effect is needs_operator. A change that hides one of these is a regression.
7. **The four axes stay isolated.** A new cross-axis channel must be a named function in section
   2.5, not an implicit read of live state.
8. **Every new config field is enforced or refused.** A knob the runtime cannot enforce does not
   load. A later-phase policy is refused, not ignored.
9. **The driver boundary stays single.** Do not give a run a second driver, make the Router a step or
   a co-driver, or let the conductor call the Router. A new control plane is a client of the run,
   not a layer inside it.

The contract is complete when a reader can answer, from this document alone:

* what a job is, and what a run is;
* how a run is started, frozen and driven;
* how a step is placed, dispatched and observed;
* what proves a step and a run;
* how artifacts and deliveries are handed off;
* what happens when a conductor, a child, a worker, a channel or a clock fails;
* why no fact is silently lost or silently declared successful.

That is the bar.

**Status: normative.** This document is a contract, not a progress report. It describes what the
runtime must do, not which phase has shipped. A phase table is in section 17.4; it is not a claim
about a particular build.
