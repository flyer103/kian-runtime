# ADR-135 — Add `pi` to the worker-delegated local agent adapters

- **Status**: proposed (PR review)
- **Date**: 2026-12-27
- **Amends**: [ADR-125](ADR-125-worker-delegated-local-agents.md) D1/D2 (closed vocabulary and adapter table)
- **Context**: [WORKER-MODEL](../WORKER-MODEL.md) §4.6, [API-CONTRACT](../API-CONTRACT.md) §8.1

## Context

KiandProto v4 closed the worker-declared local agent vocabulary at
`codex | claude | dsh | hermes | kimi`. A worker may only declare the adapters it
probed successfully, and invocation validates the name against that same closed
set.

Pi coding agent (`@earendil-works/pi-coding-agent`, verified at 1.12.0) is now
installed on the Vultr worker. Its `--mode json` runs one prompt
non-interactively and writes a session header followed by JSONL session events,
which exposes the session id, the assistant answer, token usage and cost. It can
therefore be driven the same way as the existing adapters; without an adapter it
would only be reachable through the untyped `exec` tool.

## Decision

Add `AgentKind::Pi` (wire name `pi`) to the closed adapter vocabulary. The
protocol version, the wire shapes, the per-worker declaration bound and the
tool schemas are unchanged; `pi` is just another value of the existing string.

The adapter launches:

```
pi --mode json [--model <agents.models.pi>] [--session-id <session_id>] <prompt>
```

- Probe: `pi --version` (first output line, sanitized like every other adapter).
- New run: no session flag; the `session` header's `id` becomes the returned
  opaque `session_id`.
- Resume: a later `agent_run` passes that id as `--session-id` (the flag opens
  or creates that id in the current working directory). kian still requires the
  same worker and the same working directory for a resume.
- Answer: the assistant `message_end` text blocks, joined with newlines; the
  last assistant message wins. `message_update` deltas are not accumulated.
- Usage: summed across assistant `message_end` records (`input`, `output`,
  `cacheRead`, `cacheWrite`, `reasoning`, `totalTokens`, `cost.total`), with
  `model` and `provider` taken from the message.
- Progress: `tool_execution_start` becomes a `Tool` progress line; completed
  assistant text becomes an `Output` line.

Pi provider, model and auth configuration stay the worker's own (`~/.pi/agent`
settings/auth.json and the process environment), exactly as the other adapters'
configuration does. The adapter passes no credentials or provider flags other
than the optional model override.

## Consequences

- `AgentKind::ALL` now has six entries, in probe order with `pi` last; the
  `MAX_AGENTS = 8` headroom is unchanged.
- A worker without an executable `pi` simply does not declare it; the call-time
  refusal and `agent_list` hint list `pi` together with the existing five names.
- The adapter is a worker-side subprocess with Pi's own tool policy, not a kian
  harness bridge. Pi does not become a `superagent.harness.*` loop driver here.
- Verified against Pi 1.12.0 JSON mode (session header, assistant message
  usage/cost, resume flag); the worker must configure Pi's provider and model
  before a run can succeed.
