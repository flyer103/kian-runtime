# ADR-132 — A worker-side run policy instead of approval bridging

- **Status**: accepted (owner direction, 2026-12-05)
- **Date**: 2026-12-05
- **Supersedes**: none
- **Related**: [ADR-125](ADR-125-worker-delegated-local-agents.md) (worker-delegated local agents),
  [ADR-130](ADR-130-interrupting-a-worker-agent-run.md) (cancelling a live run),
  [WORKER-MODEL](../WORKER-MODEL.md) §4.6/§8/§9, [HARNESS-BRIDGE](../HARNESS-BRIDGE.md) (the
  server-side bridge approval policy this ADR does not extend to workers)
- **Deciders**: owner

## Context

A worker-delegated agent run is launched full-access by contract: the adapter is invoked with its own
bypass-approvals flags and the worker has no approval plane
([ADR-125](ADR-125-worker-delegated-local-agents.md) D2). Kian decides *what* runs (the prompt) and
the worker decides *how* it launches (binary, environment, model, concurrency). Nobody decides
*whether this machine should run it at all*.

Approval bridging — the child CLI asks kian for an approval and kian answers with its `ask` plane —
looks like the obvious answer and is the wrong one for this path. It requires a new bidirectional
protocol family, per-run decision state on the server, an id-keyed decision oracle and a live
request/response race, and the decision would be steered in practice by the remote model that wrote
the prompt. Approvals on the server-side harness bridges exist because that harness's sandbox asks a
local human; a delegated worker run has no local human in the loop and should never grow one.

What operators actually need from a worker is a static brake: *this machine runs these adapters,
under these directories, with at most this budget.* That is a policy, not a conversation, and the
only place that can enforce it is the machine itself.

## Decision

**D1 — `agents.policy` in `kiand.yaml`, worker-local and static.**

~~~yaml
agents:
  policy:
    allow: [claude, codex]              # adapters this worker accepts runs for
    cwd_roots: ["/Users/me/work"]       # a run's cwd must resolve under one of these
    max_timeout_ms: 600000              # ceiling on one run, lower than the kernel max
~~~

An absent `policy` block means today's behaviour (no gate). A present block gates every run. Each
key is optional: `allow: []` accepts every enabled adapter, `cwd_roots: []` imposes no root
restriction, `max_timeout_ms` defaults to the kernel maximum. The values are validated at startup
and never reloaded while the daemon runs: a policy that could change mid-flight would not be
auditable, and a restart is the operator's explicit act.

**D2 — Evaluation at dispatch, before anything is consumed.** In `spawn_agent` the order is
dedupe claim → early-cancel tombstone → **policy** → adapter slot → global slot → spawn. A refused
command settles immediately, consumes no adapter slot, starts no process, emits no progress frame,
and is recorded in the dedupe cache, so a re-dispatched id answers the same refusal without
re-evaluating. A cancel that races the (synchronous) policy check may leave its tombstone behind;
nothing was started, so the refusal is the accurate settlement.

**D3 — Refusals are typed results, not adapter failures.** Wire v7 adds
`AgentResult.refused = {code, message}` with a closed code set:

| code | when |
|---|---|
| `agent_not_allowed` | the adapter is not in `policy.allow` |
| `cwd_missing` | a root list is configured and the run names no cwd |
| `cwd_outside_roots` | the run's cwd does not resolve under a configured root |
| `timeout_above_policy` | the run's effective timeout exceeds `policy.max_timeout_ms` |

A refused result carries `text: ""`, `exit_code: null`, `timed_out: false`, `partial: false`,
no `session_id`, no `usage`. It is not a timeout, not a failure and not a success: it is a
settlement that says the run never happened. The server tools surface it as an error with the
reason code and a hint that a retry on this worker is refused identically — the model must change
the request or the operator must change the config, and neither is a transient condition.

**D4 — Narrowing only; the server cannot widen the policy.** `allow` can remove adapters from the
closed set but can never introduce one (ADR-125 keeps vocabulary authority). `cwd_roots` can only
restrict, and both roots and run cwds are canonicalized (root at startup, cwd at dispatch) so a
symlink cannot walk out of a root. `max_timeout_ms` can only lower the kernel ceiling. A run that
names a cwd outside the roots is refused, never silently rewritten to the root: rewriting would
hide a server-side routing bug.

**D5 — No approval plane.** There is no live decision, no per-run human interaction, no
server→worker approval frame and no per-run permission subject. This ADR replaces approval bridging
for the worker path ([WORKER-MODEL](../WORKER-MODEL.md) §9) rather than implementing it: a refusal
is a policy fact decided before the run exists, and it never depends on who is asking.

## Adversarial review

| Failure / boundary | Answer |
|---|---|
| Crash between the policy check and recording the result | Nothing was spawned; the id is still unrecorded, so a re-dispatch re-evaluates the same static policy and answers the same refusal. |
| `allow` names a disabled adapter, or a declared one that is no longer on PATH | Disabled adapters are already refused by the adapter gate; a vanished binary already fails its probe at startup, so the adapter is never declared. The two gates do not contradict each other: both refuse. |
| Symlink swapped between the cwd check and the spawn | A residual TOCTOU window remains. The root list is a hygiene control, not a sandbox: the adapter runs full-access by contract, so a policy cannot be a security boundary and is not presented as one. |
| cwd exists at check, deleted before spawn | The adapter fails to spawn; the honest failure is the adapter's own, and the policy is not blamed. |
| Server sends a cwd outside the roots | Refused with `cwd_outside_roots`; no rewriting, no silent substitution. |
| Same run through `agent_start` | Both tools dispatch through `spawn_agent`; the gate is not duplicated and cannot diverge. |
| Cancel racing the policy check | The tombstone is left behind and pruned later; the refusal settles because no process existed to kill. |
| Policy edited while runs are live | Config is read at startup; the running daemon keeps the policy it validated. A restart is the explicit act that changes it. |
| Refusal repeated by a prompting loop | The result is deterministic and cheap (no slot, no process), and the tool hint names the non-transient cause. The dedupe cache additionally answers an identical re-dispatch without re-evaluating. |

## Alternatives considered

- **Approval bridging (the rejected baseline).** Rejected: a live bidirectional control channel on
  the worker path, per-run decision state on the server, an id-keyed oracle, and a decision the
  remote model can steer. It also contradicts ADR-125 D7 (the worker path has no server-side
  control plane).
- **Server-side policy in `kian.yaml`.** Rejected: the server cannot see the worker's filesystem or
  its installed adapters, and a policy the worker does not enforce is a lie. The worker already owns
  launch policy ([ADR-125](ADR-125-worker-delegated-local-agents.md) D2); this extends that
  ownership to the run decision.
- **A per-run `allow_full_access: true` field on `AgentCommand`.** Rejected: the caller is the
  model, so the field would be the model granting itself authority. Consent must come from the
  operator's config, not from the request.
- **A per-run filesystem sandbox.** Rejected here: the adapters own their own sandbox flags, and
  confining them is a different layer with different semantics (and different failure modes). The
  root list is deliberately weaker and honestly described as such.

## Consequences

- An operator gets a static brake on delegated agent runs without a control channel: the worker
  accepts, narrows or refuses, and the refusal is visible to the model as a typed settlement.
- A run that the policy refuses costs no adapter slot and no process, so a misrouted prompt cannot
  pin a worker's concurrency.
- The wire grows one optional result field and one version (v6 → v7).
- The policy is one more thing an operator must reason about; an absent block is unchanged
  behaviour, so existing deployments are untouched.

## Non-goals

- Live approvals, prompts to a human, or any per-run decision subject.
- Sandboxing the adapter beyond its own flags.
- Rewriting or repairing a rejected request.
- Reloading policy without a restart.
- Per-tool or per-command allowlists inside one adapter run.
- Exposing the policy through `agent_list` or any other tool result.

## Slices

- **S1** — core types (`AgentRefusal`, `AgentRefusalCode`, `AgentResult.refused`), both proto
  halves at v7 with goldens, and the result-shape test.
- **S2** — `AgentSettings.policy`, the `check_policy` evaluator, the `spawn_agent` insertion and
  the L1 endpoint test (a refused run starts no process).
- **S3** — `kiand` config: `agents.policy` parse, validation and startup canonicalization, with
  fail-closed tests.
- **S4** — server tool surface (`agent_run`/`agent_status`/`agent_start` paths) with the typed
  reason and hint, plus the L2 tool test.
- **S5** — docs: this ADR, API-CONTRACT §8 (v7 frames/upgrade), WORKER-MODEL §4.6/§7/§8/§9, SPEC
  §5 row, DESIGN crate map and the operator surfaces.
