# ADR-128 — Worker agents after the first cut: bounded replay, progress, resume (KiandProto v5)

- **Status**: accepted (owner gate, 2026-12-05)
- **Date**: 2026-12-05
- **Context**: [ADR-125](ADR-125-worker-delegated-local-agents.md), [ADR-126](ADR-126-kimi-adapter-targets-kimi-code-cli.md), [ADR-127](ADR-127-kimi-adapter-reads-stream-json.md), [WORKER-MODEL](../WORKER-MODEL.md) §4/§5/§7/§8, [API-CONTRACT](../API-CONTRACT.md) §8, [JOB-MODEL](../JOB-MODEL.md) §9
- **Amends**: ADR-125's non-goals (progress, resume, usage) and its adapter table; the v4 one-shot path stays the default fallback.

## Context

ADR-125 shipped one delegation shape: one prompt in, one final answer out, on the
worker machine. It is honest and it works — five adapters answered on the
development machine — but the live run exposed five gaps that matter as soon as
the owner moves real coding and assistant work onto it:

1. **A large answer can lose its only replay protection.** The endpoint result
   cache drops any recorded frame above `dedupe.max_entry_bytes` (default
   256 KiB, `kian-endpoint/src/dedupe.rs:41`). An agent answer may legally be
   1 MiB. A re-dispatched command id then re-runs a **non-idempotent** agent,
   which is the one thing the cache exists to prevent (WORKER-MODEL §4.2).
2. **The transport has no byte ceiling.** The line pumps read an unbounded
   `BufReader::lines()` (`kian-endpoint/src/tcp.rs:47` and
   `kian-exec/src/connection.rs:540`). A 1 MiB answer, a 6 MiB binary patch
   or a hostile peer has no guard between the socket and memory.
3. **The worker's environment is all-or-nothing.** An agent child inherits the
   daemon's whole environment, including any GitHub token the operator exported
   for a publish. There is no opt-in allowlist and no way to say "this adapter
   gets only these variables".
4. **Every run is opaque and every turn starts over.** A 20-minute run reports
   nothing until it ends; a second turn cannot continue the CLI's own session.
   All five CLIs have a resume handle and four have a machine-readable stream,
   so the absence is a choice, not a limitation.
5. **Cost and concurrency are invisible.** Four adapters report token usage;
   `agent_run` does not carry it. One `max_concurrent` slot is held for the
   whole run, so a 52-second `kimi` turn can block a one-second `exec`.

The owner's direction is explicit: this is the worker-side delegation path, not
a server-side harness. ADR-049 is not reopened. The additions below make the
existing black box replay-safe, bounded, resumable and observable; they do not
turn it into a bridge.

## Decision

Two slices. **T1** is local hardening with no wire change and ships first.
**T2** is KiandProto v5 and ships on top of T1.

### T1 — Bound the existing path (no protocol change)

| Change | Value | Why |
|---|---|---|
| `dedupe.max_entry_bytes` | 8 MiB default (was 256 KiB), configurable 1 KiB … 64 MiB | Covers a 1 MiB answer after JSON escaping with headroom; the cache file cap (64 MiB) and entry cap (512) still bound disk. A value below the maximum legal agent frame refuses startup rather than silently skipping records. |
| Transport frame ceiling | `MAX_FRAME_BYTES = 8 MiB`, both sides, both pumps | Every legal v4 frame fits; a longer line closes the connection with one audit line instead of growing memory. This is a transport guard, not a new frame. |
| `agents.env_passthrough` | list of names; absent/empty = inherit all (today's behavior); non-empty = `env_clear()` + `PATH`, `HOME`, `TMPDIR`, `LANG` + the listed names | The operator opts into a smaller environment; a GitHub token is not passed unless it is named. Missing names are simply absent, never an error. |
| `agents.models.<adapter>` | optional model string, passed with the adapter's own flag (`--model` / `-m`) | Model choice is worker configuration, never a server or model argument. The adapter table stays code. |
| `agents.max_concurrent.<adapter>` | positive integer, default 1 | A per-adapter semaphore inside the endpoint; a run waits for its adapter's permit under the same `timeout_ms` bound. Exhaustion is refused honestly, never silently queued past the run bound. |

T1 changes no frame, no queue column and no tool schema. A v4 peer keeps
working; the only observable differences are that large answers now survive a
re-dispatch, an oversized line is refused, and the worker-side launch policy has
three more knobs.

### T2 — KiandProto v5: progress, resume, usage, priority

`PROTOCOL_VERSION` moves 4 → 5 in both `kian-exec` and `kian-endpoint`;
goldens change in the same commit. v4 workers are refused `version_mismatch`;
there is no shim (WORKER-MODEL §7).

#### D1 — `AgentCommand` gains a resume handle and a priority

```json
{
  "agent": "claude",
  "prompt": "continue the refactor",
  "cwd": null,
  "timeout_ms": 1800000,
  "session_id": "0f3a...",
  "priority": 0
}
```

`session_id` is opaque to the server: at most 128 bytes, no control characters,
echoed back from a previous `AgentResult`. The worker maps it to the adapter's
own resume flag (claude `--resume`, codex `exec resume`, dsh
`--session-id`, hermes `--resume`, kimi's `-S/--session`); a null value starts
a fresh CLI session. The server never interprets or validates the value beyond
its byte bound, and never uses it to route.

`priority` is an integer in `[-100, 100]`, default 0. It orders the worker
queue row (higher first, then `created_at`); it does not preempt a running
command, does not change a lease, and is clamped by the server. It is exposed
only on `agent_start` (synchronous `agent_run` has no queue wait worth
prioritizing). `session_id` is an optional argument on both run tools: a caller
echoes the handle a previous result reported to continue that CLI session.

#### D2 — `AgentResult` gains usage, a session handle and a partial marker

```json
{
  "text": "done",
  "exit_code": 0,
  "timed_out": false,
  "stderr_tail": null,
  "text_truncated": false,
  "session_id": "0f3a...",
  "partial": false,
  "usage": {
    "input_tokens": 1234,
    "output_tokens": 56,
    "cache_read_tokens": 900,
    "cache_write_tokens": 0,
    "reasoning_tokens": 0,
    "total_tokens": 1290,
    "cost_usd": 0.0123,
    "model": "claude-sonnet-4-5",
    "provider": "anthropic"
  }
}
```

- `session_id`: the adapter's resume handle, present iff the CLI emitted one.
- `usage`: every field optional; absent for kimi, which reports no usage, and
  for any adapter that does not emit a machine-readable usage block. A null
  usage is not a zero; it means "not observed".
- `partial`: true iff the run was killed at its bound and `text` is what had
  arrived. `text_truncated` remains the separate output-cap flag. A timed-out
  run with no text is `partial: false`.

#### D3 — `agent_progress` is a worker frame, not a session event

```json
{"type":"agent_progress","id":"<command id>","seq":3,"phase":"output","text":"editing src/lib.rs","at_ms":1730000000000}
```

- `phase` is one of `start | output | tool | end`; `text` is at most 4 KiB
  after truncation; `seq` is strictly increasing per command.
- It is best-effort. A lost frame is not replayed, never changes the final
  result, and never enters the endpoint dedupe record. A reconnect loses the
  progress tail; the command result survives.
- The server stores the last 4 KiB in `async_jobs.progress` (a JSON
  `{seq, phase, text, at_ms}` object, migration v10) and redacts it with the
  assembled `SecretRedactor` before writing. It does not emit a session event:
  progress is operational telemetry, not model-visible context, and putting it in
  the event stream would make every token of a sub-agent a durable session fact.
- `agent_status {job_id}` reads that row (status, progress, session_id, usage
  when settled). No wire round trip and no model-visible schema change.

#### D4 — Queue and store

- `exec_queue` gains `priority INTEGER NOT NULL DEFAULT 0` (migration **v9**).
  Claim order becomes `priority DESC, created_at ASC`. Rows written before v9
  are priority 0.
- `async_jobs` gains `progress TEXT` (migration **v10**). It already carries
  `kind` from v8.
- `WorkerCommand::Agent` carries the new fields; `CommandOutcome::Agent` carries the
  widened result. The `exec` and `fs` families keep priority 0 and no progress.
- The endpoint's result cache records an agent result up to the new
  `max_entry_bytes`; the frame ceiling is checked before decode and before
  send.

#### D5 — Adapter table (v5)

The v4 full-access invocation is unchanged. v5 adds only the resume, model and
usage/progress extraction columns:

| Agent | Resume | Model | Usage / progress source |
|---|---|---|---|
| `claude` | `--resume <id>` | `--model <m>` | `--output-format stream-json --verbose`: `result.result` answer, `session_id`, `usage` (snake_case), `total_cost_usd`; `assistant`/`tool_use` events for progress |
| `codex` | `codex exec resume <id>` (the resume subcommand takes no `-C`; a resumed session keeps its recorded cwd) | `-m <m>` | `--json`: `thread.started.thread_id`, `item.completed.agent_message.text`, `turn.completed.usage`; NDJSON progress |
| `dsh` | first run without `--session-id`, then `--session-id <id>` | `-m <m>` | `--json`: `session.sessionId`, `final.text`, `status.step_end.usage` (camelCase); NDJSON progress |
| `hermes` | `--resume <id>` | `-m <m>` | `--usage-file <path>` (tokens, `session_id`, `estimated_cost_usd`, `model`, `provider`); **no progress stream**; the session handle comes from that file |
| `kimi` | `-S/--session <id>` | `-m <m>` | `stream-json`: `session.resume_hint.session_id`, `assistant`/`tool` events for progress; **no usage** |

A missing resume flag in an installed CLI version is not a startup failure: the
adapter returns the run honestly and omits `session_id`, exactly as a missing
usage block omits `usage`.

#### D6 — Tools

| Tool | Change |
|---|---|
| `agent_run` | Gains an optional `session_id` argument; result gains `session_id`, `usage`, `partial`. The schema still names no agent or model. |
| `agent_start` | Gains optional `session_id` and `priority`; still returns a job id. |
| `agent_status` | New: `{job_id}` → `{job_id, status, progress, session_id?, usage?}`. A job id that is not an agent job is refused with the same typed error as an unknown job. |
| `agent_list` | Unchanged. |

Schemas still name no agent and no model. The new fields are result-only.

### D7 — Failure and degradation (additions to ADR-125 D6)

| Condition | Observable behavior |
|---|---|
| A resume id the CLI rejects | Non-zero exit, `text` and `stderr_tail` as usual; the adapter does not retry without the id (a silent fresh run would hide the failure). |
| Progress above 4 KiB | Truncated; the final answer is unaffected. |
| Progress frames lost | `agent_status` shows the last stored seq; the run still settles once. |
| Frame above 8 MiB | Connection closes with a named transport error; the row is re-driven as a transport failure, not settled as a completed run. |
| Adapter concurrency exhausted | The command waits under `timeout_ms`; on expiry it returns `timed_out` with no spawn. |
| Cache entry above the new cap | If the operator lowers `dedupe.max_entry_bytes` below the legal result, startup refuses; a runtime record above the cap is logged and skipped as before (the cache is not silently unbounded). |
| v4 worker against v5 server | `version_mismatch`, the worker backs off; parked rows stay parked. |
| v5 worker against v4 server | The worker's hello is refused; upgrade kian first, workers second. |

### D8 — What v5 still is not

No transcript, no attachments, no streaming token-by-token to the model, no
mid-run steer/interrupt, no approval bridge, no server-side model choice, no
event mapping, no resume across a different worker. A resumed run is a new
command on the same worker; the worker still owns the CLI session. ACP remains
out of scope (the earlier evaluation stands).

## Adversarial review

| Point of failure | Question | Answer |
|---|---|---|
| Crash between enqueue and dispatch | Lost or duplicated? | Queue-first; row pending; re-driven when a route appears. |
| Agent result larger than the old cache cap | Re-run after restart? | T1 raises the cap to 8 MiB and the transport ceiling to 8 MiB; a result above the cap is refused at record time with a log, never silently re-run as if cached. |
| Progress frame races the result | Does progress resurrect a settled row? | Progress is ignored unless the row is inflight; the final result is the only settlement. |
| Duplicate progress seq | Duplicate UI lines? | `seq` is monotonic; the store keeps the last only; a stale seq is dropped. |
| Resume id from another worker | Cross-worker session hijack? | The id is opaque and bound to the command; the server does not route by it. A worker that does not know it fails honestly. |
| Priority starvation | Can a low-priority row starve? | Priority orders only the queue; leases, re-drive and the queue timeout still bound every row. |
| Env allowlist breaks an adapter | Silent empty answer? | Missing names are absent; the adapter's own failure is surfaced with `stderr_tail`. |
| Model flag unsupported | Wrong model? | The CLI exits non-zero; the adapter reports it. No fallback to a default model. |
| 8 MiB frame | Memory blowup? | The pump refuses before decode; the connection closes; the row is re-driven honestly. |
| Progress secrets | Leak into DB/logs? | Redacted before store; final text remains on the ordinary unredacted tool-result path, stated as before. |
| Rolling upgrade | Mixed v4/v5? | Version match is exact; no shim. |

## Alternatives considered

| Alternative | Why rejected |
|---|---|
| Only raise the text cap and keep the cache at 256 KiB | The cache would still skip the largest, most expensive results — exactly the ones a re-run must not repeat. |
| Stream every token as a session event | Makes sub-agent output durable model context and breaks the "one answer" contract; progress is operational telemetry. |
| Let the server choose the model | Puts launch policy back in server hands; ADR-125 D2 keeps it on the worker. |
| ACP as the transport | Still needs a client adapter per CLI and a JSON-RPC session; the one-shot path already works and ACP v2 is preview. |
| A second queue table for agents | Duplicates leases, re-drive, dedupe and wait semantics; one queue with a kind is enough. |
| Retry a rejected resume without the id | Hides a real failure and silently starts a new context. |
| Per-adapter queue at the server | The server does not know which adapter a worker will run until dispatch; the worker owns the semaphore. |

## Consequences

- T1: one new worker config block and one cache option; no wire change.
- T2: `PROTOCOL_VERSION` 4 → 5; migrations v9 (priority) and v10 (progress);
  one new frame (`agent_progress`), one widened command, one widened result,
  one new tool (`agent_status`).
- `agent_run` remains the simple path; `agent_start` + `agent_status` is
  the long-run path with progress and a resume handle.
- kimi contributes no usage; hermes contributes no progress; the result shape
  says so instead of inventing zeros.

## Invariants preserved

- Event stream stays the only truth; progress is not an event.
- Queue-first, at-least-once, once-only settlement, bounded re-drive and the
  endpoint dedupe are reused; the cache cap now covers legal agent results.
- Worker launch policy stays worker-side; no schema names an agent or a model.
- ADR-049 stands: no worker harness, no `LoopDriver` on the worker.
- The narrow waist is intact: core types in `kian-core`, adapters in
  `kian-endpoint`, transport in both proto files, queue/tools in
  `kian-exec`.

## Non-goals

- Transcripts, attachments, token-by-token streaming to the model.
- Steering, interrupting or approving a running sub-agent.
- Resuming a session on a different worker.
- Server-side model, reasoning or environment selection.
- ACP, event mapping, or a worker-side harness.
- Redaction of the final answer beyond the ordinary tool-result path.

## Implementation slices

| Slice | Content | Acceptance (observable) | Level |
|---|---|---|---|
| S1 | T1 cache cap + frame ceiling + `agents.env_passthrough`/`models`/`max_concurrent` | A 1 MiB agent result survives a re-dispatch from the cache; a 9 MiB line closes the connection; an allowlisted run sees only the listed variables; an unsupported model fails honestly | L1 + L2 |
| S2 | v5 core types + both protos + goldens + migrations v9/v10 | A v5 command/result/progress round-trips byte-identically; v4 is refused; a pre-v9 row decodes priority 0; a pre-v10 row has no progress | L1 |
| S3 | adapters: resume, usage, progress, model, semaphore | Live claude/codex/dsh/hermes/kimi each resume a prior turn and report the handle; usage appears where the CLI reports it; progress appears for the four stream adapters | L2 + L3 |
| S4 | queue priority + progress store + `agent_status` + tool result fields | Priority orders claims; progress is capped/redacted; status reads the row; a settled result carries usage/session/partial | L1 + L2 |
| S5 | docs: ADR, API-CONTRACT §8, WORKER-MODEL §4/§7/§8, SPEC/DESIGN | `docs_map` passes; every changed surface names its owner section | L1 |

## Verification at implementation time

The v4 baseline (codex 0.174.0 and hermes 0.23.6 clean; claude 2.1.336 and dsh
0.2.2-rc.5 clean once their environment is supplied; kimi 2.9.0 clean through the
stream-json reader) was re-run with a resume turn and usage assertions. On the
owner machine every adapter answered, every adapter reported a session handle,
every adapter accepted that handle back, and four of five reported usage:

| Adapter | Answer | `session_id` | Resume turn | `usage` |
|---|---|---|---|---|
| `codex` 0.174.0 | OK | `thread_id` | OK (no `-C` on resume) | input/output/cache/reasoning |
| `claude` 2.1.336 | OK | `session_id` | OK | input/output/cache + `cost_usd` |
| `dsh` 0.2.2-rc.5 | OK | `sessionId` | OK | input/output/cache/total |
| `hermes` 0.23.6 | OK | from the usage file | OK | full usage + model/provider |
| `kimi` 2.9.0 | OK | `resume_hint` | OK | none (not reported) |

The negative cases are recorded, not omitted: hermes has no progress stream and
kimi reports no usage. Progress for the other four is asserted at L2 through the
durable job row rather than treated as model-visible content.
