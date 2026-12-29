# ADR-138 — Worker wait turns park, lifetime budgets wrap up, and stalled loops report

- **Status:** accepted.
- **Date:** 2026-12-29.
- **Related:** [ADR-024](ADR-024-resident-per-episode-budget.md) (per-episode resident budgets),
  [ADR-030](ADR-030-exec-wait-bounds-and-budget-stop.md) (thread completion and parent reports),
  [ADR-055](ADR-055-session-budget-gate.md) (session token budgets),
  [ADR-128](ADR-128-worker-agent-bounds-progress-resume.md) (worker agent bounds, progress and resume),
  [WORKER-MODEL §4.5–§4.6](../WORKER-MODEL.md), [SPEC §4](../../docs/SPEC.md).

## Context

The Vultr worker logs from 2026-12-27 and 2026-12-28 show eight worker sessions ending on the
128-turn lifetime iteration budget. The two most recent (`bb712a65…` and `6313064e…`) spent
82 and 83 of their provider turns polling `agent_status` for external coding-agent jobs started
with `agent_start`. Their last dozens of turns were successions of the same 30-second
`agent_status` call. In `bb712a65…` the awaited `async_result` was admitted on the same drain
where the 128th turn ended; the loop still stopped before using it and the worker was recorded
`thread/completed{status: interrupted}` with no report.

The runtime already had the right waiting primitive: when a worker loop settles or stops while
its own `agent_start` job has no admitted `async_result`, `WorkerLoopDriver` returns
`LoopOutcome::AwaitingAsync`, the worker ends `awaiting_input` (resumable), and the completion
wakes the same session. A polling loop never reaches that terminal outcome, so the park is never
offered. Each `agent_status` call is an ordinary provider turn and therefore a `turn/start`
counted against `drain.max_iterations`.

Independently, `kian-loop` checked `used >= max_iterations` and returned `Stopped` with no
warning, no final-report turn, and no visibility into repeated turns that returned identical
tool results. A worker that hit the ceiling lost its in-flight report even when it had useful
partial findings in the event stream.

## Decision

### D1 — A wait-only agent-status turn parks the worker

After a worker turn completes, `WorkerLoopDriver` inspects the last completed turn. When every
tool call in it is a successful `agent_status` call for a job started by this worker whose
`async_result` has not been admitted, the turn was waiting, not work. The worker returns
`LoopOutcome::AwaitingAsync` immediately instead of starting another provider turn. The session
ends `awaiting_input`; the ordinary async completion admits its `async_result` and resumes it.

The check is a pure projection over the session stream (`pending_async_job_ids` and
`last_turn_waits_for_async`), uses no process state, and applies to no turn containing another
tool call. A single `agent_status` call can still record a progress snapshot before the worker
ends its turn. The `agent_start` and `agent_status` tool descriptions and the worker prompt now
prefer ending the turn over polling.

### D2 — Lifetime loops reserve a wrap-up window and a tools-disabled final report turn

For `BudgetScope::Lifetime` loops with `max_iterations >= 3`, the ReAct loop reserves
`clamp(max_iterations / 8, 2, 8)` turns, capped at `max_iterations - 1`:

- When the remaining turns are at most the reserve but still greater than one, the loop appends
  one synthetic `input/admitted` notice (role `user`, `synthetic: true`, content prefixed
  `[kian-budget-notice]`, additive `kian_wrap_up: true`). It tells the model to stop new
  exploration, checkpoint or commit the current work, and prepare the report. Tools remain
  available for this wrap-up window.
- On the last allowed turn, the loop appends one final notice (`[kian-final-turn]`), clears the
  tool schemas for that request, and requires a text answer. The provider turn also refuses to
  dispatch tools: any tool calls returned on this turn are dropped, the text becomes the report
  when present, and a tool-call-only response is a soft failure. The final notice is a
  lifetime latch: once entered, tools are disabled for the rest of the loop, and at most
  `WRAP_UP_MAX_FINAL_TURNS = 4` final-report turns after the notice are allowed. After that
  bound the loop returns `Stopped`, not another provider turn.
- The final answer follows the ordinary eligible-input rule. If the worker parks for a live
  async job after producing a report, the persisted final notice lets the resumed loop produce a
  fresh final turn that can include the completion, within the four-turn bound.
- `LoopOutcome::Stopped` with the iteration-budget reason remains the fallback when
  `max_iterations < 3` or for resident loops. The four-turn final bound returns `Stopped` with a
  wrap-up-specific reason. A final turn that produces no report (empty response or tool calls
  without text) returns `SoftFailed`, which the worker records as `failed`, never `completed`;
  the honesty rule is unchanged.

The notices are ordinary context-bearing events: they are persisted before the request, marked
synthetic, stripped by `strip_synthetic`, and never rewrite earlier messages. The additive
`kian_wrap_up` marker makes the evidence gate's last-user-input slice ignore the notices; once a
final notice exists, the slice ends at the last real input before it, so a later async result or
steer cannot invalidate `tool_result_since_last_user_input` while tools are disabled. No new
event kind, wire field, or configuration knob is introduced.

### D3 — Three no-progress comparisons force the same final report

For lifetime loops, the loop folds completed tool turns from the stream into signatures of
`(tool name, canonical arguments, error flag, output)`. A turn is no-progress when every
signature in it also appeared in the immediately preceding tool turn. Three consecutive
no-progress comparisons (four identical tool turns in a row) trigger the tools-disabled final
turn with a `[kian-final-turn]` notice that states the stall. A new call, a changed result, or
any other output resets the streak.

The stall check runs before the budget check's final window, so a loop that repeats identical
work ends earlier than its remaining budget would require. It is scoped to `Lifetime` loops;
per-episode residents keep their ADR-024 park behavior.

### D4 — Runtime enforcement, then prompt guidance

Parking and wrap-up are enforced by the runtime even when a model ignores prompt guidance. The
prompt and tool descriptions explain the preference for ending a turn after `agent_start` and
for using `agent_status` only as a single progress snapshot. The runtime behavior is not made
dependent on the prompt being followed. Only a turn whose calls are all successful
`agent_status` calls on pending jobs is wait-only; a turn that also performs other work keeps
its ordinary iteration cost.

## Consequences

- A wait-only polling loop on an external agent job records at most one progress snapshot per
  wait, not one iteration per poll. The worker resumes with its remaining budget when the
  completion arrives; a turn that also performs other work is not wait-only.
- A parked worker cannot observe or cancel the child job itself until the job's own bound ends it
  or an operator stops it; `agent_start.timeout_ms` is the worker's control over that bound.
- Once the final notice is committed, tools stay disabled for the rest of the loop; a
  park/resume can refresh the final report but cannot return to implementation. The final-turn
  bound (four) ensures a non-settling report path stops instead of looping.
- Long workers end with a final report and a normal `thread/completed{completed}` when the model
  produces the report; the job conductor receives the existing report shape, with the report
  text required to state any unfinished or blocked work.
- A final report can still be partial. Code changes are preserved only when the model commits or
  pushes them during the wrap-up window; the runtime preserves the report and the event history,
  not an uncommitted working tree.
- A worker with a live async job still parks instead of completing; a report produced immediately
  before that park is regenerated after the completion so it can include the result.
- Existing small-budget tests (`max_iterations < 3`) and resident loops keep their previous
  behavior. No database migration, wire change, or new configuration is required.

## Verification

- `kian-loop` unit tests pin the reserve and wrap-up plan, including the resident and tiny-budget
  boundaries.
- `kian-loop` integration tests drive the real engine with scripted providers: near-limit wrap-up
  produces a tools-disabled final report turn within `max_iterations`; repeated identical tool
  turns produce a stalled final report before the budget.
- `kian-superagent` tests pin the wait-only-turn projection and a `WorkerLoopDriver` drive that
  returns `AwaitingAsync` without writing `thread/completed` or a parent report.
