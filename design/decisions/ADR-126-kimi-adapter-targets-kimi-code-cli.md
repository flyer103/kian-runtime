# ADR-126 — The `kimi` adapter targets Kimi Code CLI 2.x

- **Status**: accepted (2026-12-04)
- **Date**: 2026-12-04
- **Amends**: [ADR-125](ADR-125-worker-delegated-local-agents.md) D2 (the `kimi` row)
- **Context**: [WORKER-MODEL](../WORKER-MODEL.md) §4.6

## Context

ADR-125 D2 mapped the `kimi` adapter to the CLI installed at the time, the
deprecated `kimi-cli` 1.x, with `kimi --print --yolo <prompt>`. That install
was broken during the original verification, so the row was marked unverified.

`kimi-cli` is now end-of-life: the vendor replaces it with Kimi Code CLI 2.x
(installed here at 2.9.0), and the old uv tool is uninstalled. The new prompt
mode takes the prompt through `-p/--prompt`, and it rejects `--yolo` and
`--auto` when combined with `--prompt` (`error: Cannot combine --prompt with
--yolo`), because prompt mode is already non-interactive.

## Decision

The `kimi` adapter launches `kimi -p <prompt>`. The prompt stays one argv
element; the wire, the probe (`--version`), the declaration and the queue shape
are unchanged. The adapter still carries no approval flags — prompt mode has no
approval channel, so the run is the CLI's own headless behavior rather than an
interactive bypass mode.

## Consequences

- [ADR-125](ADR-125-worker-delegated-local-agents.md) D2's `kimi` row and its
  "stays unverified" verification note describe the retired `kimi-cli`; this
  record supersedes them.
- The probed version is the Kimi Code CLI version (2.9.0 here), and a machine
  still running `kimi-cli` 1.x is not declared.
- Verified live against Kimi Code CLI 2.9.0: `kimi -p "Reply with exactly OK"`
  exits 0 with the answer on stdout; the CLI's reasoning stream goes to stderr,
  which a successful run does not surface.
- If a future Kimi Code CLI reintroduces prompt-mode permission flags, the
  adapter table is amended the same way.
