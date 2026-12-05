# ADR-130 — Interrupting a worker agent run (KiandProto v6)

- **Status**: accepted (owner direction, 2026-12-05)
- **Date**: 2026-12-05
- **Context**: [ADR-125](ADR-125-worker-delegated-local-agents.md) §D6 and its non-goals, [ADR-128](ADR-128-worker-agent-bounds-progress-resume.md), [WORKER-MODEL](../WORKER-MODEL.md) §4.6/§8/§9, [API-CONTRACT](../API-CONTRACT.md) §8
- **Amends**: ADR-125's non-goal "live steer / interrupt" — interrupt only; steer stays out.

## Context

ADR-125 gave the worker one delegation shape: a prompt in, a final answer out. Stop was honest
about what it could do — the server settled the row and discarded the answer, while the CLI kept
running until its kill bound (default 30 minutes, maximum 6 hours). A caller that gave up on a
20-minute `codex` run therefore left a full-access process editing the worker's workspace for the
rest of the bound, invisibly: the row was terminal, nothing could observe or stop the child, and a
later run of the same agent raced it for the same files.

Two server paths produce that state today:

- `agent_start` → `AsyncJobs::stop` marks the row `cancelled` and notifies observers; no frame is
  sent to the worker (`crates/kian-exec/src/async_tool.rs:194`).
- `agent_run` returns at its wait bound, and the tool result says the run keeps executing
  (`crates/kian-exec/src/agent_tool.rs`, `WaitPolicy::Caller` timeout arm).

The worker already has a hard kill path: `run_with_progress` kills the process group at the kill
bound and reports `timed_out`. What is missing is a way for the server to *ask* for that same
action early. The owner's direction is explicit: this is still worker-side delegation, not a
server-side harness (ADR-049 is not reopened), and the operation is **cancel**, not steer — no
prompt injection, no approval flow, no mid-run editing of the run.

## Decision

### D1 — One control frame, cancel only

Protocol v6 adds one server → worker frame:

```json
{"type":"agent_cancel","id":"<command uuid>"}
```

It names one in-flight `agent_command` by its command id and asks the worker to stop that run. It
carries no reason, no prompt, no priority and no replacement instruction: a cancelled run is over,
and a caller that wants different work starts a new command. There is no new worker → server frame;
the settlement is the ordinary `agent_result` for that id, now carrying `cancelled`.

### D2 — Worker semantics

The worker owns the process, so it owns the meaning of cancel:

1. **Registration precedes every wait.** `spawn_agent` registers a one-shot cancel channel for the
   command id before it waits for the per-adapter gate or the concurrency semaphore, so a cancel
   during admission is not lost. A cancel observed in either wait returns a `cancelled` result
   without spawning anything.
2. **Early cancel is remembered briefly.** A cancel may overtake its `agent_command` on the wire
   (different writers on the same connection, or a re-dispatch). The worker keeps a bounded
   tombstone of recently cancelled ids (300 s, at most 512 entries, oldest pruned first); a command
   that matches a tombstone settles `cancelled` immediately and never starts a process. Tombstones
   are process-local and are not persisted: after a worker restart there is nothing left to cancel.
3. **A running child is killed by process group.** Cancel takes the same path as the kill bound:
   kill the process group (the adapter is spawned with `process_group(0)`), then the child, then
   reap it with a 5 s bound. A run that ignores SIGTERM does not survive the cancel.
4. **Cancel is idempotent.** A duplicate cancel, a cancel for an unknown id, and a cancel that
   arrives after the result are all ignored; none of them produces a second result or an error
   frame. The first settled result wins and is recorded in the endpoint result cache, so a
   re-dispatch of that command id returns the cancelled result instead of re-running the agent.
5. **Cancellation is not a spawn failure.** A cancelled run answers `agent_result` with
   `cancelled: true`, `exit_code: null`, `timed_out: false`, and the text that had arrived.

### D3 — Result shape

`AgentResult` gains one member:

| Field | Meaning |
|---|---|
| `cancelled` (bool, default `false`) | true iff the server asked to stop this run and the worker did |

The rest follows the v5 rules: `partial` is true iff text had arrived (`partial = cancelled && !text.is_empty()`,
and the timed-out rule is unchanged), `text_truncated` reflects the usual 1 MiB truncation, and
`session_id`/`usage` are reported when the CLI had already emitted them. `stderr_tail` is omitted for a
cancelled run: the operator asked for it to stop, so the CLI's shutdown noise is not evidence.

### D4 — Server paths that send it

Cancel is best-effort at the same level as any other frame, and every path that abandons an
in-flight run sends it:

1. `agent_start` → `stop`: after the row is settled `cancelled` and observers are notified, the
   server sends `agent_cancel` for that command id **iff** the row was `inflight`. Sending after
   settling keeps the durable truth first; a lost frame only means the child runs to its bound, the
   pre-v6 behavior.
2. `agent_run` → wait-bound expiry: the tool already returns "the answer is discarded"; it now also
   sends the frame, so the discarded answer is not paid for twice.
3. `agent_status` observers and the async observer loop: the same timeout arm sends the frame
   before it settles the row `abandoned`.
4. A queued row cancelled before dispatch sends nothing — there is no process — and its state
   transition is unchanged.
5. Route loss, a worker restart and a server crash are **not** cancel: there is no connection to
   carry the frame, and the worker's kill bound remains the backstop. The row's outcome is decided
   by the existing lease/abandon rules, never by an assumed cancel.

### D5 — Version

`PROTOCOL_VERSION = 6` in both halves. The version policy is closed (API-CONTRACT §9): a v5 worker
against a v6 server, and a v6 worker against a v5 server, both fail the handshake with
`version_mismatch` and a terminal, actionable line. There is no negotiation and no degraded mode —
a server that cannot cancel must not silently accept a worker that believes it can.

### D6 — What does not change

- No queue, lease or placement semantics change; cancel never changes a row's state machine.
- No event kind changes: a cancelled run is still reported through the tool result and the async
  job row, never as a session event, and the agent's text never becomes model context except as the
  tool result the model already receives.
- No new authority: cancel rides the same authenticated connection as the command, names only ids
  issued on that connection, and cannot reach another worker's run.
- `agent_progress` stays best-effort: frames that race the cancel are dropped, and only the final
  `agent_result` settles the row.

## Adversarial review

| Failure point | Behavior |
|---|---|
| Cancel overtakes `agent_command` | Tombstone settles the command `cancelled` without spawning (D2.2) |
| Cancel arrives twice | Second is ignored; one result, one cache entry (D2.4) |
| Cancel arrives after the result | Ignored; the settled result stands |
| Worker dies between accepting the command and spawning | Existing spawn-error path; cancel has nothing to kill |
| Server crashes after sending cancel, before settling the row | Lease expiry re-drives the row; the worker's cached cancelled result answers the re-dispatch, so the agent is not run twice |
| Row is `pending` (never dispatched) | No frame; `mark_abandoned`/settle path unchanged |
| Cancel while a progress frame is in flight | Progress may still arrive; it never settles, and the final result is `cancelled` |
| Adapter ignores SIGTERM | Process-group kill, then `child.kill`, then a 5 s reap bound (same as the kill bound) |
| Cancel for a static pinned endpoint | Same worker path; the frame is identical |
| Hostile peer sends cancel for a foreign id | Only ids this worker is running (or tombstoned) match; no cross-worker effect and no error oracle |

## Alternatives considered

- **Live steer (inject a prompt mid-run).** Rejected: it needs a per-CLI input channel, changes the
  audit story (the model saw something the event stream never recorded) and belongs to a bridge,
  not to this path. ADR-125's non-goal stands.
- **SIGTERM then escalate.** Not chosen as the contract: the adapters are opaque CLIs; a process
  group kill is the only action whose completion the worker can bound.
- **Kill via a generic `exec` command.** Rejected: the server does not know the worker's process
  ids, and a shell-level kill is not attributable to a command id.
- **Treat the wait bound as the cancel.** Rejected: that is the status quo the ADR exists to fix —
  the caller's give-up is not the worker's stop.

## Consequences

- A caller that gives up on a run now stops paying for it within one frame round-trip plus the reap
  bound, instead of up to six hours.
- The workspace race between an abandoned run and its successor disappears for the common case.
- Cancelled runs are distinguishable from failures and from timeouts in the tool result, the async
  row and the audit log.
- The endpoint result cache now also protects a cancelled answer, so the non-idempotent agent is
  never restarted by a re-drive.

## Invariants preserved

- The event stream is still the sole truth: cancel is an operational frame, and the run's outcome
  reaches the model only as the ordinary tool result.
- Persist-what-you-send: the tool result that describes the cancelled run is the committed one.
- Narrow waist: `kian-core` gains one field and one constant; the daemon half stays in
  `kian-endpoint`, the server half in `kian-exec`.
- Honesty over completion rate: `cancelled` is its own outcome, never mapped onto success or
  failure.

## Non-goals

- Live steer, prompt injection, interruption with a replacement instruction.
- Approval bridging, model selection, resume across workers (unchanged non-goals of ADR-125).
- Persisting a cancel request: it is an operational intent, not durable state.
- Cancelling an `exec` or filesystem command; this frame is for agent runs only.

## Implementation slices

- **S1** — `AgentResult.cancelled` + `AgentCancel` in both protocol crates, version 6, goldens.
- **S2** — worker: cancel registry, tombstone, cancel-aware admission, cancel-aware wait, cancelled
  settlement; L2 test kills a real child process group.
- **S3** — server: route/backend `cancel_agent`, `stop`, wait-bound and observer paths; L2 test
  observes the frame on a TCP pair.
- **S4** — docs (this ADR, API-CONTRACT §8, WORKER-MODEL, SPEC, DESIGN) and user docs.
- **S5** — L3: one real adapter run cancelled through `agent_start` + `stop`, asserting the child is
  gone and the row is `cancelled`.

## Verification at implementation time

- L1: goldens for both protocol crates; `AgentResult` round-trip with and without `cancelled`;
  tombstone pruning and idempotence unit tests.
- L2: worker test that starts a long `sh`-shaped adapter and asserts the process group is dead after
  cancel; server test that asserts exactly one `agent_cancel` frame is written for a stop.
- L3: real CLI (claude or codex) started via `agent_start`, stopped, row `cancelled`, no surviving
  child.
