# ADR-125 — Worker-delegated local agents (KiandProto v4)

- **Status**: accepted (owner gate, 2026-12-03)
- **Date**: 2026-12-03
- Amended by [ADR-126](ADR-126-kimi-adapter-targets-kimi-code-cli.md): the `kimi` row targets Kimi
  Code CLI 2.x (`-p/--prompt`) after `kimi-cli` 1.x was retired; the D2 table's kimi row and its
  "unverified" note are the state at acceptance.
- **Context**: [WORKER-MODEL](../WORKER-MODEL.md) §4/§5/§6/§7, [API-CONTRACT](../API-CONTRACT.md) §8,
  [HARNESS-BRIDGE](../HARNESS-BRIDGE.md), [ADR-032](ADR-032-worker-declared-capabilities.md),
  [ADR-049](ADR-049-per-agent-harness-selection.md)

## Context

A worker machine already runs arbitrary programs: `exec` takes an argv vector and the daemon
forwards it, as the same user, with no sandbox. What the worker domain does **not** have is a typed
notion of *which agent CLIs are installed here* and *one honest way to hand one of them a task*.

Three consequences drive this decision:

1. **The catalog stops at the machine.** `list_workers` reports a worker's capabilities, which are
   opaque, operator-declared strings. Nothing reports "this machine has `claude` 2.1.318 and
   `codex` 0.166.0". A selector has to guess, and a wrong guess costs a full `exec` round trip.
2. **Delegation is hand-rolled.** A model that wants Claude Code or Codex to do a piece of work must
   build an argv vector itself: which binary, which full-access flags, where the answer lands. That
   puts launch policy in the model's hands, makes every call different, and gives back an opaque
   `ExecResult` blob with no shared shape. ADR-030 recorded what this looks like in practice: a
   delegated worker ran a CLI agent for 23 minutes behind a 60 s sync wait, and the model slept and
   polled 60 times.
3. **The bridge is not this.** [HARNESS-BRIDGE](../HARNESS-BRIDGE.md) runs an external harness as a
   kian `LoopDriver` **on the kian host**: it owns the prompts, tools, sandbox and model choice of a
   whole worker session. ADR-049 fixed the axis — a harness is a property of the worker *template*,
   not of the exec machine — and a bridged agent may never carry `exec_worker`. What the owner asks
   for here is the opposite placement: one prompt in, one final answer out, executed **on the worker
   machine**, as a tool call inside an ordinary kian session.

## Decision

### D1 — Declaration: `register.agents` (v4)

`EndpointFrame::Register` gains an optional `agents` array of `{name, version}` objects, ordered by
the worker's probe order, omitted when empty (every v3 register byte is unchanged). The vocabulary
is **closed** at v4: `codex | claude | dsh | hermes | kimi`. `name` is one of those five, at most 16
bytes; `version` is the sanitized first line of the CLI's own `--version` output, at most 64 bytes;
the list holds at most 8 entries (headroom for vocabulary growth, not a promise).

The worker declares only adapters it **probed successfully at startup** — the probe runs the
adapter's own `--version` with a bounded timeout (`agents.probe_timeout_ms`, default 5 000 ms); a
missing, non-executable or hanging binary is simply not declared, and never blocks startup. One probe
per process, not one per registration: a reconnect re-declares the same list, so a flapping link does
not produce a flapping catalog.

The server re-sanitizes (trim, drop unknown names, duplicates, over-limit entries and malformed
versions) with **one audit line**, and the registration still succeeds — the ADR-032 rule: a bad
declaration is never a new refusal reason.

The semantics are ADR-032's, extended by one sentence: **a declaration is evidence of a successful
probe at registration time. It is neither authority nor a live guarantee.** A binary can disappear
between declaration and run; the run then fails honestly (§ D6) and a re-registration refreshes the
declaration.

### D2 — Execution: `agent_command` / `agent_result` (v4)

New command family, additive on the wire:

- server → worker: `agent_command {id, cmd: AgentCommand}`
- worker → server: `agent_result {id, result?: AgentResult, error?: CommandError}`
- `AgentCommand`: `{"agent":"codex"|"claude"|"dsh"|"hermes"|"kimi","prompt":"<string>","cwd":<string>|null,"timeout_ms":<u64>|null}`
- `AgentResult`: `{"text":"<string>","exit_code":<i32>|null,"timed_out":<bool>,"stderr_tail":<string>|null,"text_truncated":<bool>}`

Bounds, all checked on the side that can enforce them:

| Bound | Value | Enforced by |
|---|---|---|
| `prompt` | 256 KiB | server, before a row is created |
| `text` | 1 MiB | worker truncates, sets `text_truncated: true` |
| `stderr_tail` | 4 KiB | worker keeps the tail |
| `timeout_ms` | 1 000 … 21 600 000; default `agents.timeout_ms` (1 800 000) | worker clamps and kills at the bound |
| `cwd` | non-empty, no `..` | server lexical check, worker re-check (the §6 rule: a guard, not a sandbox) |

**The worker owns launch policy.** The server sends an agent *name* and a prompt; it never sends an
argv vector, an environment, or a flag. The argv template per adapter — binary path, full-access
flags, prompt transport (stdin or argv), answer extraction — lives in the worker's adapter table,
which is code, not configuration the server can influence. `agents.bins` may override a binary path
and `agents.disabled` may skip an adapter; nothing can add an adapter.

This deliberately does **not** add authority: `exec` already runs any program as the same user
(WORKER-MODEL §6). What it adds is a typed, configured, observable shape for a delegation, and it
keeps launch flags out of model hands.

Full-access flags per adapter (the owner's requirement: full access, no approval prompts). These
flags are the adapter's own contract and are re-verified against the installed CLI version at
implementation time:

| Agent | Full-access invocation |
|---|---|
| `claude` | `claude -p --dangerously-skip-permissions --permission-mode bypassPermissions` |
| `codex` | `codex exec --dangerously-bypass-approvals-and-sandbox --skip-git-repo-check -C <cwd>` |
| `dsh` | `dsh headless --permission-mode danger-full-access --approval-policy never` |
| `hermes` | `hermes --yolo -z <prompt>` (the prompt must follow `-z`) |
| `kimi` | `kimi --print --yolo` (unverified — see open items) |

### D3 — The queue carries a third kind

`CommandKind` gains `Agent` (`"agent"`); `WorkerCommand` gains `Agent(AgentCommand)`;
`CommandOutcome` gains `Agent { result: AgentResult }`. `exec_queue.kind` is a plain TEXT column with
no CHECK constraint, so the new value needs no queue migration; rows written before v4 carry
`'exec'` and decode exactly as before.

`async_jobs` has no `kind` column and stores its payload as an `ExecCommand`. It gains a nullable
`kind` TEXT column with `DEFAULT 'exec'` (migration **v8**, sqlite and postgres; v7 is the
registry's `agents` column), and `AsyncJob.cmd` widens to `WorkerCommand`. Pre-v8 rows decode as
the exec family.

Everything else about delivery is unchanged and inherited: queue-first by worker id, at-least-once
with command-id correlation, bounded re-drive, the endpoint's 24-hour result cache, honest
phase-specific waits (WORKER-MODEL §4).

### D4 — Tools: `agent_run`, `agent_start`, `agent_list`

Three tools, mounted for every worker endpoint **regardless of what that worker declared**. A
declaration change must not alter a prompt or a schema byte (WORKER-MODEL §5), so the guard is at
invocation time, not at mount time.

| Tool | Shape | Behavior |
|---|---|---|
| `agent_run` | `{agent, prompt, cwd?, timeout_ms?}` | Synchronous, exactly like `exec`: a `timeout_ms` above the caller's wait bound is refused **before** a row exists, naming `agent_start`; a run that outlives the bound returns the honest `timed_out`/`still_running`/row-state result and the worker keeps running it. |
| `agent_start` | `{agent, prompt, cwd?}` | Enqueues an async job row (same table, lease, observer, and `stop` escape hatch as `start`). Default path for anything long. |
| `agent_list` | `{}` | A local read of the server's registry projection for this endpoint: `{"endpoint_id", "agents":[{"name","version"}], "source":"live"|"cached_declaration"|"static_pin"}`. No wire round trip, no event, no row. |

`stop` is reused unchanged: it settles the job row; it does not signal the running subprocess (there
is no cancel frame in v4 — same as `exec`).

No schema mentions an agent name. The names appear only in `register.agents`, `agent_list` results,
`list_workers` rows (`agents`, next to `capabilities`), and `kian workers` output.

An invocation naming an agent the worker did not declare is a typed tool error that names
`agent_list`; an invocation on a static-pin endpoint is a typed refusal — a static pin declares
nothing (ADR-032 D4), so there is no evidence to act on.

### D5 — Registry cache and catalog

`endpoint_registry` gains a nullable `agents` TEXT column (migration **v7**, after v6's
`dispatch_attempts`), written by the same
declaration upsert that writes `capabilities`; heartbeat/detach upserts never touch it; a
registration that omits the key clears it. `list_workers` rows gain `agents` under the same
`declaration_stale` rule, and `kian workers` prints it.

### D6 — Honest failure and degradation

The dangerous failure mode here is not a wrong answer; it is a result that claims more than was
observed, or a metered side effect that runs twice.

| Condition | Observable behavior |
|---|---|
| Agent not declared by the worker | Tool error before a row exists: `worker "<id>" did not declare agent "<name>"` + hint to call `agent_list`. |
| Declared, but the binary vanished | `agent_result.error{code:"spawn"}` whose message names the agent and says the declaration is stale; the declaration is not silently rewritten. |
| Non-zero exit | `text` (whatever the CLI printed), `exit_code`, `stderr_tail`; `is_error: true` on the tool result. |
| Kill bound reached | `timed_out: true`, `exit_code: null`; the process **group** is killed, because agent CLIs spawn children. |
| Output above 1 MiB | Truncated, `text_truncated: true`. Never a silent cut. |
| `stop` during a run | The job row settles `cancelled`; the subprocess keeps running to its kill bound and its result is discarded. Stated, not hidden. |
| Prompt above the cap | Refused before a row exists. |

### D7 — Stacked on ADR-049, without reopening it

This ADR does not make the worker a harness host and does not give the worker a `LoopDriver`. The
kian session remains the only loop of record; its ReAct loop calls a tool, and the tool happens to
delegate to a program on another machine. Consequences ADR-049 fixed stay fixed: harness selection
is still per worker template, a bridged agent still may not declare `tools:` or carry `exec_worker`,
and `worker_inner = Bridge | Dsh | React` is untouched.

What this ADR explicitly gives up, compared with a bridge: no event mapping, no progress stream, no
steering or interrupting a sub-agent mid-turn, no approval surface, no session resume, no model
selection from the kian side, no per-tool-call observability inside the delegated agent. The
delegation is a black box that returns one answer.

## Adversarial review

Walked the failure points before writing code, per the repository process:

| Point of failure | Question | Answer in this design |
|---|---|---|
| Crash between the model's call and the enqueue | Is a delegation lost or duplicated? | Nothing durable was written; the tool call fails and the model retries. No row, no run. |
| Crash after enqueue, before dispatch | Is the row lost? | No: queue-first, row `pending`, re-driven when a route appears. |
| Worker crash mid-run | Is the result invented? | No: row stays `inflight`/`pending`, bounded re-drive, then `abandoned` — "may have run, result unknown". |
| Server restart mid-run | Double spend? | A re-drive within the endpoint's 24-hour result cache answers from the recorded frame without re-running. Beyond the TTL a re-run is possible — accepted, bounded by `workers.queue_max_redrives` (default 1), and stated in the docs. |
| Duplicate `agent_command` id | Two agents for one call? | No: the endpoint's dedupe claims the id before spawning and records the frame before sending; a concurrent duplicate joins the first execution (ADR-037). |
| Concurrent runs on one worker | Queue starvation? | An agent run occupies one `max_concurrent` command slot for its whole duration — an operator consequence, documented, not silently reshaped. |
| Declaration changes between `agent_list` and a run | Stale evidence? | The run re-checks the declared list at the server and the worker answers honestly if the binary is gone. No cached "authority". |
| Rolling upgrade | Half-compatible peers? | `PROTOCOL_VERSION` 3 → 4 in both halves; a v3 worker is refused `version_mismatch` and keeps its backoff; no shim (WORKER-MODEL §7). Parked rows stay parked. |
| Downgrade after v4 wrote agent rows | Unreadable rows? | A downgraded kian cannot decode `kind='agent'` rows — the same property v2 fs rows have. Documented as unsupported while such rows exist. |
| Timeout semantics | Two meanings in one knob? | No new knob: the dispatch wait stays `queue_timeout`; the kill bound is `timeout_ms`; the tool reports which one fired (`row_state`, `still_running`, `timed_out`). |
| Secrets in output | Leak via events? | No new redaction path is invented; the text travels the same tool-result path as `exec`, which is unredacted by design. Stated as a non-goal rather than implied to be safe. |

## Alternatives considered

| Alternative | Why rejected |
|---|---|
| Do nothing; let models keep calling `exec` with a hand-built argv | Every call invents launch policy, the catalog stays silent about installed agents, and the ADR-030 failure mode (23-minute CLI behind a 60 s sync wait) repeats. |
| Put the bridge on the worker (make kiand a harness host) | Reopens ADR-049 on the wrong axis: a harness is a property of the worker *template*; it would move prompts, tools, sandbox and model choice to the exec machine and split the loop of record. |
| A capability name per agent (`--capability codex`) | Capabilities are operator strings, not probe evidence; ADR-032's whole point is that the running process is the source of truth. |
| Open the vocabulary to any program name | Turns a typed delegation into `exec` with a nicer name, and makes the declaration unbounded. Growth is a new decision record. |
| Server-side argv templates | Puts launch policy (full-access flags, binary paths) under the model's influence, and drifts from the machine that actually has the binary. |
| A new HTTP/RPC route for agent runs | Agent runs are worker commands; the queue, leases, dedupe, wait semantics and result cache already exist. A new route would duplicate all of it. |
| Stream the delegated agent's output | Needs a progress/stream frame family, event mapping, and backpressure — a bridge-sized problem, out of phase 1. |
| Detect agents on every handshake | A flapping link would flap the catalog, and every reconnect would cost five `--version` spawns. One probe per process is enough evidence for a declaration. |

## Consequences

- `PROTOCOL_VERSION` moves 3 → 4 in `kian-exec` and `kian-endpoint`, goldens updated in the same
  commit; kian upgrades first, workers second.
- Two additive migrations: registry `agents` (v7), `async_jobs.kind` (v8).
- Three new tools per worker endpoint; three new config keys and one switch on the worker side.
- The catalog gains a fact per worker that a selector can use, and the model gains a typed way to
  spend a local agent's tokens — with `agent_run`'s wait bound pushing anything long to
  `agent_start`.
- A worker that installs no agent CLIs declares nothing, mounts the same tools, and answers every
  `agent_run` with the same typed refusal. No schema difference.

## Invariants preserved

- Event stream stays the only truth; no new event kind, no new table beyond the two additive columns.
- Queue-first, at-least-once, once-only settlement, bounded re-drive, 24-hour endpoint dedupe: all
  reused, none redefined.
- No membership or declaration data in a prompt or a schema; names appear only in results.
- The narrow waist is intact: the vocabulary lives in `kian-core`'s agent module, adapters live in
  `kiand`, the transport family in `kian-endpoint`, the queue and tools in `kian-exec`; no
  provider or channel concept enters `kian-core`.
- ADR-049's gate stands unchanged.

## Non-goals

- Event mapping, progress streaming, steering, interrupt, approval bridging, session resume,
  sub-agent transcripts.
- Model or reasoning selection from the kian side; per-run environment, extra args, or a tool
  allow-list from the server.
- Cancelling a running subprocess (`stop` settles the row only).
- Agent-based routing (`agent_run` targets the session's bound worker; there is no "pick a worker
  that has codex" selection), pricing/quotas, or per-agent concurrency limits.
- Declarations on static-pin endpoints (`hello` is unchanged; ADR-032 D4 repeats).
- A Windows process-group kill (Unix process groups only; other targets fall back to
  `kill_on_drop`).
- Redaction of agent output beyond what the ordinary tool-result path already applies.

## Implementation slices

**Phase 1 (this change).** Phase 2 candidates are listed in the non-goals.

| Slice | Content | Acceptance (observable) | Level |
|---|---|---|---|
| S1 | `AgentName` closed set + `AgentDeclaration`/`AgentCommand`/`AgentResult` + caps; `PROTOCOL_VERSION` 3 → 4 both crates; goldens | A register with `agents` round-trips byte-identically; a v3 register is refused `version_mismatch`; an unknown name is rejected at the worker and dropped (with an audit line, registration still succeeding) at the server | L1 |
| S2 | `kiand` adapters: probe, argv table, prompt transport, answer extraction, process-group kill, truncation | Against fixture scripts that emit a version and an answer: declared when the probe succeeds, absent when it fails; a 3 s bound kills a sleeping script and reports `timed_out`; 1 MiB+1 output is truncated with the flag set | L1 + L3 (real CLIs) |
| S3 | `kiand` config (`agents:` + flags) + startup probe + declaration in `register` | An invalid name refuses startup; `enabled: false` declares nothing and refuses runs; a live `kiand` against a stub server sends `agents` with the probed versions | L1 + L2 |
| S4 | Queue: `CommandKind::Agent`, `CommandOutcome::Agent`, migrations v7/v8, store ops, kind-aware dispatch | Insert/claim/settle an agent row on sqlite and postgres; a pre-v8 async row still decodes as exec; a duplicate id settles once | L1 + L2 |
| S5 | Tools: `agent_run`/`agent_start`/`agent_list`, mount in `plugins.rs`, wait-bound refusal, typed refusals | Schema bytes identical whether the worker declared agents or not; a long `agent_run` is refused before a row exists; `agent_list` reports `source` correctly for live, registry-only and static-pin endpoints | L1 + L2 |
| S6 | Docs: this ADR, API-CONTRACT §8, WORKER-MODEL §4–§10, HARNESS-BRIDGE cross-reference, runbook, SPEC/README enumerations | `cargo test -p kian-cli --test docs_map` passes; every changed surface names its owner section | L1 |

Verification at implementation time (live, on the development machine):

- `codex-cli` 0.166.0 and `hermes` 0.23.6 each returned a clean final answer; codex's answer is read
  from its `-o` last-message file, everything else from stdout. `hermes` requires the prompt to
  follow `-z`, so the template orders flags before it.
- `claude` 2.1.318 and `dsh` 0.2.2-rc.5 launched and failed honestly (not logged in, missing API
  credential); neither needed an adapter change and both are environment failures, not wiring ones.
- `kimi` stays unverified: the local install is broken (a dangling entry point), so its adapter is
  covered by fixture tests only until a working install is available.
