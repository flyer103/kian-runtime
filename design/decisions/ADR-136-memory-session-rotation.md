# ADR-136 — Memory sessions rotate in a deterministic chain and carry their notes forward

- **Status:** accepted (owner gate, 2026-12-21).
- **Date:** 2026-12-21.
- **Related:** [MEMORY-MODEL §5.1](../MEMORY-MODEL.md#51-memory-session-chain-p3b-2),
  [API-CONTRACT §4](../API-CONTRACT.md#4-operational-plane--post-opsrpc),
  [EVENT-MODEL §3](../EVENT-MODEL.md#3-kind-catalog-24-additions-only),
  [SPEC §5](../../docs/SPEC.md#agent-memory-p1p2-p3a-and-p3b-1-landed-p3b-designed),
  [ADR-016](ADR-016-memory-as-events.md), [ADR-040](ADR-040-runtime-resident-rotation.md).

## Context

The memory contract treats one operator-created memory session as a scope's note
stream, and makes `memory.session` both the creation-time injection source and the
`memory_dream` target. A completed dream returns `Settled`; the engine ends the
session with `completed`, which is terminal. Every new range on that session is then
refused with `-32003`, and the contract tells the operator to use a fresh memory
session.

Starting a fresh session is not a rotation: the new session is empty, while
injection reads only the one configured `memory.session`. Pointing the config at the
new session loses all earlier notes from the injected index; leaving it on the old
session makes every new dream fail. There is no note-copy or cross-session fold path,
so recurring dreaming cannot accumulate memory.

Resident sessions already solved the analogous bounded-context problem with an
explicit, deterministic successor chain (ADR-040). Memory needs the same shape,
with one extra property: the successor must inherit the predecessor's effective
notes, because memory is what exists to cross the session boundary.

## Decision

**D1 — one deterministic chain per scope, anchored by `memory.session`.** The
configured `memory.session` remains the chain anchor (usually the original
operator-created session); it is not rewritten on every rotation. The successor of
a session is `SessionId(uuid5(predecessor.0, "kian:memory:successor"))`. A rotated
session's `session/created` carries the additive key
`{"memory":{"scope":<str>,"predecessor":<uuid-str>}}`; the legacy anchor carries no
such key. The chain is walked forward from the anchor by derived successor ids.
Metadata mismatch (scope or predecessor) stops the walk fail-closed instead of
blessing a foreign stream as part of the chain.

**D2 — an explicit `memory_rotate` operation opens the active head.** New ops method
`memory_rotate {}` requires the `memory:` section and configured `memory.session`
(otherwise `-32005`). It walks the configured chain to its tail. A non-terminal tail
is returned unchanged (`rotated:false`); a terminal tail gets one deterministic
successor created through `Engine::create_session_with` (`rotated:true`). The result
is `{"session":<uuid>,"rotated":<bool>,"predecessor":<uuid|null>}`. Retries and
concurrent rotations derive the same successor id and `create_session_with` is
idempotent, so they converge on one session. The new session starts empty and is
not awakened.

A new CLI verb `kian memory rotate [--config <path>] [--json]` calls the ops method
and prints/returns the active head. `kian memory create` keeps its meaning: create
an independent root session. `memory_dream` does not implicitly rotate: a terminal
target still answers `-32003`; callers rotate first and use the returned session.

**D3 — dream idempotency is chain-wide.** When the target session is a member of
the configured memory chain, the caller must check every segment reachable from
the configured anchor (not only the target session) for an existing dream header
for `(source, [from, to))`. A range already dreamed in any segment is a no-op
forever, preserving D6 across rotation. A target that is not a chain member keeps
the per-session idempotency rule. If the chain cannot be walked, the request is
refused instead of falling back to a partial scan. `memory_dream` remains one
marked inbox row on the target session.

**D4 — the first dream of a successor carries the notes forward.** When a rotated
session's first drain reaches `Settled`, `DreamDriver` appends the predecessor
snapshot's effective `memory/note` payloads (the latest event for each subject) to
the new session before appending the dream's own drafts. The snapshot is the
nearest non-empty predecessor segment: the immediate predecessor when it carries
notes, otherwise the walk continues back through the `memory.predecessor` markers
until a segment with notes is found. The copy is raw payload bytes,
so `derived_from`, `verified_by` and additive redaction reports survive unchanged.
It happens even when the new answer parses to zero drafts. Dedupe on
`(subject, derived_from)` makes a crash/retry resume without duplicates; later
seqs still win, so the new dream's revisions override carried claims. DreamDriver
remains the only `memory/note` writer: the copy rides its fenced drain append path,
not an ops-side store write.

The predecessor read is a narrow `kian-memory` seam supplied by the assembly (the
dreamer crate keeps its existing waist: it does not depend on `kian-store`). The
assembly resolves the chain backwards from the predecessor marker and returns the
nearest non-empty snapshot's effective payloads; a missing or unreadable snapshot
is an honest zero with the existing read-failure counter; metadata mismatches are
refused before rotation.

**D5 — reads resolve to the latest non-empty snapshot segment.** Starting from the
given session (or the configured anchor for injection), walk the deterministic
successor chain while the session exists. Select the latest segment that has at
least one `memory/note` event; if none has one, select the tail. Injection and
`kian memory list|show|search|map|verify` read that one segment through the existing
`scan_kind` index, fold, renderer and provenance marker. This keeps per-event seq,
event ids and `source_seq` meanings intact and avoids a cross-session note fold.
During the window between rotation and the successor's first completed dream the
successor is empty, so reads fall back to the predecessor and never expose an empty
index. A read that resolves forward reports the resolved session id.

**D6 — chain segments are retained online.** The archive/retention sweep skips
sessions in the configured memory chain. Walking from the anchor relies on every
segment existing; archiving an old segment would silently truncate successor
discovery even though the newest head already carries the snapshot. New chain
segments are small note streams; keeping them is cheaper than a second durable
index. The sweep resolves the configured chain before archiving and refuses the run
if `memory.session` is malformed, unknown, archived, or the chain metadata is
inconsistent — an unresolvable chain is never treated as empty. A deployment that
has already archived its anchor must point `memory.session` at an online chain
member before enabling rotation.

**D7 — the slice is dormant until first use.** With no successor present, an
existing single-session deployment reads, dreams and injects byte-identically to
before. The new `session/created.memory` key is additive and only emitted by
`memory_rotate`; the deterministic helper lives beside the memory assembly, not in
the core model. Legacy anchors without the key are the first segment.

**D8 — first slice and verification.** Land the successor helper plus metadata,
`memory_rotate` ops/CLI, chain-wide dream idempotency, DreamDriver carry-forward
and resolver, retention exclusion and read-verb resolution. Acceptance:

- L1: deterministic/distinct successor golden vector; rotate idempotency and
  concurrency; metadata mismatch fails closed; carry dedupe and crash resume; an
  unparsable dream still carries the snapshot; empty-successor read fallback;
  chain-wide dream dedupe.
- L2 (real server/CLI + sqlite): legacy anchor with notes -> rotate -> dream ->
  rotate -> dream accumulates subjects and revisions; injection sees old and new
  notes; an empty rotated head does not break injection; terminal `memory_dream`
  still refuses unless the caller uses the new head; retention sweep leaves the
  chain online.
- L3: deployment runbook exercises `rotate` before `dream` and confirms the
  injected index still contains the original subjects. Not claimed until run.

## Adversarial review

| Worst point | Consequence | Answer |
|---|---|---|
| crash after `memory_rotate` creates the successor, before any dream | empty idle successor exists | retry returns the same head (`rotated:false`); reads resolve to the last non-empty predecessor; no notes lost |
| crash during carry appends | partial carried notes | fenced drain retry re-runs carry; `(subject, derived_from)` dedupe skips what already landed, then completes remaining copies before new drafts |
| crash after the end write | terminal successor with snapshot | full snapshot is in the new segment; next rotation chains from it |
| same source range requested on a new segment | duplicate dream / notes | chain-wide header check makes it a no-op before admission |
| two replicas call rotate at once | two sessions? | deterministic successor id + idempotent `create_session_with`; both converge to one session |
| injection during the empty-head window | empty memory index | resolver picks the last segment with notes (the predecessor) |
| retention archives an old segment | successor walk stops early | this slice excludes configured chain segments from archive; migration points config at an online member first |
| legacy root has no `session/created.memory` | chain start unknown | configured anchor is by definition segment zero; its absence is expected |
| carried note's text contains a secret | secret re-exposed | raw payload was already redacted when first written; redaction report stays; carry performs no model call |
| rolled back binary reads the anchor | stale notes only | point `memory.session` at the latest head before rollback: it contains the carried full snapshot |

## Alternatives considered

- **Keep the memory session non-terminal and accept later dream rows.** Smallest
  code change, but every new dream request replays all prior dream prompts and
  answers in the dreamer's context; cost grows without bound and it breaks the
  currently documented settle/terminal semantics. Rejected.
- **Copy notes in the ops plane at rotate time.** An ops-side `memory/note` write
  violates the layered iron rule and the single-writer rule; a drain seam (D4)
  keeps the copy inside the fenced execution path. Rejected.
- **Fold notes across all segments at every read.** No copy, but `memory/note`
  carries only a per-session seq; cross-segment ordering forces synthetic seqs,
  breaks event-id-based `memory show`, and changes injected provenance semantics.
  Carry-forward keeps all existing byte contracts intact. Rejected for this slice.
- **Make `memory_dream` auto-create a successor on a terminal target.** Convenient,
  but hides session creation inside a read-like verb and widens `-32003`'s meaning.
  Explicit `memory_rotate` is the gate-safe first slice; auto-rotation can be
  layered later if the operator wants it.

## Rollback

The behavior is dormant until `memory_rotate` is called. Existing streams, reads
and writes are byte-identical without a successor. Rolling back the binary after a
rotation requires setting `memory.session` to the latest rotated head (its carried
snapshot is complete) because the rolled-back code does not walk the chain.
