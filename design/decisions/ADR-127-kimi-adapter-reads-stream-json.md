# ADR-127 — The `kimi` adapter reads the stream-json transcript

- **Status**: accepted (2026-12-04)
- **Date**: 2026-12-04
- **Amends**: [ADR-126](ADR-126-kimi-adapter-targets-kimi-code-cli.md) (output parsing only)
- **Context**: [WORKER-MODEL](../WORKER-MODEL.md) §4.6

## Context

ADR-126 established that the `kimi` adapter launches prompt mode (`kimi -p
<prompt>`) because Kimi Code CLI 2.x rejects `--yolo` and `--auto` together
with `--prompt`. That decision stands. The text output, however, is a display
format, not an answer transport:

- a successful answer is prefixed with a `• ` UI bullet (`"• OK"` for a request
  to reply with exactly `OK`);
- when the answer is streamed, the final stdout line can stay empty while the
  process still exits 0 (`"alpha\nbeta"` arrived with empty stdout), which the
  adapter would surface as a successful but empty run.

Both were observed against Kimi Code CLI 2.9.0. The CLI's reasoning prose goes
to stderr, which a successful run does not surface.

## Decision

The `kimi` adapter launches `kimi -p <prompt> --output-format stream-json` and
keeps the last non-empty `{"role":"assistant","content":…}` record as the
answer. If the transcript cannot be parsed, the raw stdout is kept as before.

The prompt stays one argv element; the wire, the probe (`--version`), the
declaration, the queue shape and the absence of approval flags are unchanged.
ADR-126's decision about the launch mode remains in force; this record only
fixes how the answer is read.

## Consequences

- `agent_run` returns the model text, not the CLI's UI decoration; exact-reply
  requests round-trip cleanly.
- The reasoning stream stays on stderr, so a successful run still carries no
  `stderr_tail`.
- Verified live against Kimi Code CLI 2.9.0: the five-adapter run declares
  `kimi 2.9.0`, and its answer is `OK` for a request to reply with exactly
  `OK`.
