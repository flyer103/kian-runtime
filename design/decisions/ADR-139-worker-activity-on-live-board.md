# ADR-139 — Worker activity (busy/idle) on the live worker board

- **Status:** proposed (gate review).
- **Date:** 2026-12-29.
- **Related:** [API-CONTRACT §5.6](../API-CONTRACT.md), [WORKER-MODEL §2.1/§3.2](../WORKER-MODEL.md),
  [CHANNEL-DSH §4](../CHANNEL-DSH.md), [ADR-021](ADR-021-runtime-worker-membership.md),
  [ADR-134](ADR-134-worker-live-read-surface.md).

## Context

The live worker board (`GET /workers`, ADR-134) answers whether each known worker is reachable
(`online | draining | offline`). It cannot answer the operator's next question: is this worker
already working, or free to take a new delegation? The panel shows only the liveness state, and the
only place busyness exists today is the spawn-admission predicate `busy_owner` / `thread_liveness`
([WORKER-MODEL §3.2](../WORKER-MODEL.md)). The CLI board and the model-only `list_workers` tool
project `bound_session`/`bound_thread`; the HTTP board omitted them because they cost a store
projection per request (ADR-134, non-goals).

Deriving busyness in the DSH panel from its own run projection would be cheaper in wire terms and
wrong as a worker status: the panel only sees worker sessions it spawned or discovered since it
started, so work from cron, other channels, the CLI or a prior panel process reads as `idle`. A
worker status must come from the process that owns membership and binding truth.

## Decision

**D1 — `activity` is an orthogonal per-row field.** `GET /workers` rows gain
`activity: "busy" | "idle" | "unknown"`. `state` keeps its liveness meaning; the four combinations
are real (`online`/`draining`/`offline` × `busy`/`idle`). The change is additive: the response's
`view` stays `"live"`, no existing field changes meaning, and clients ignore unknown keys
(API-CONTRACT §9.2).

**D2 — busy is the binding overlay, not inference.** `busy` means at least one live bound worker
session holds the worker id, or a never-started reservation is still inside its per-id queue
timeout; `idle` means no live binding holds it. This is the same pure machinery spawn admission
uses: `bound_workers` over the committed `thread/started` lineage plus `thread_liveness` over each
candidate worker session. `failed`, `interrupted`, `awaiting_input` and `awaiting_budget` still
hold the worker; `completed`, `cancelled` and `rotated` release it. An offline worker with a live
bound session is `offline` + `busy`. `busy` means "not free to take a new delegation", not "a model
call is in flight right now".

**D3 — unknown is an honest outcome.** If the binding projection cannot be read for a row, its
`activity` is `unknown` — never `idle`. A failed liveness read for one candidate degrades only that
row; a failed registry read still answers 500 `worker_board_unreadable`. A client must not treat a
missing field (older server) as `idle` either: it omits the activity label unless the row reports
an explicit value.

**D4 — bounded reads; no identifiers added.** The projection uses the CLI board's bounded reads:
one indexed `endpoint_registry` read, one indexed `thread/started` kind read per stream for the
lineage (across all streams, so a router rotation is not a blind spot), and the liveness kinds of
candidate worker sessions — never a full stream replay. Cost is bounded by stream count, not store
bytes. `bound_session`/`bound_thread` stay CLI/`list_workers`-only; the board exposes the
`activity` outcome only. No cache in the first slice; if a measured deployment exceeds the 10 s
poll budget, a serve-process derived cache may be added without changing the row shape.

**D5 — display-only, never authority.** Admission, routing, busy checks and release eligibility
keep reading the live directory and committed streams in-process. No scheduler may consume
`activity`, and no new write route, metrics key or event kind is introduced.

**D6 — the panel renders, it does not infer.** dsh-kian's existing `/dsh-kian/api/workers` proxy
passes the body through verbatim, so the feature needs no host route change, bridge field or extra
poll. The badge keeps its liveness-count rules and tone, and appends a busy count only when
activity is known; worker rows show `state · activity`; an explicit `unknown` is labelled and a
missing field is omitted. Polling stays at 10 s and is a sample, not a stream, with no smoothing.

**D7 — slices.** S1 kernel contract, activity projection and tests; S2 plugin rendering and tests;
S3 live L2/L3 verification.

## Adversarial review

| Worst point | Consequence | Answer |
|---|---|---|
| serve restarts between samples | `state` is `offline` for every id | `activity` is derived from committed bindings, so a still-live bound session reads `offline · busy`, not a fabricated idle; registry-only ids with no binding read `offline · idle` |
| router session rotates | old bindings missed if only the current router stream is read | lineage scans `thread/started` across all streams, the same read the CLI board performs |
| a candidate worker stream read fails | an undecidable binding could read as free | that row is `activity: unknown`; never `idle`, and the rest of the board still serves |
| a never-started reservation has no accepted input | it would read `idle` and the next spawn still refuses | inside the per-id queue timeout it is `busy`; after the timeout it is released, matching `busy_owner` |
| worker connection drops while a session is live | naive logic maps offline to free | `state` and `activity` are orthogonal: `offline · busy` is an expected combination |
| several live bindings for one id (malformed stream, impossible under 1:1) | ambiguous owner | `busy` (the worker is held); no owner identifiers are exposed, so nothing is guessed |
| tunnel or kian is down | panel has no sample | unchanged: badge reads `workers unknown`; never zero and never idle |
| older kian without `activity` | panel shows a wrong default | field absent → no activity label; only an explicit `unknown` renders the unknown label |
| a worker flaps between 10 s samples | stale-looking state | same as ADR-134: an explicit sample at `now_ms`, no smoothing; the popover exposes sample age |
| poll cost on a large store | every 10 s poll scales with history | kind-index reads bounded by stream count, not a replay; measure on a populated deployment before deciding on a derived cache |
| a scheduler uses `activity` | display fact becomes authority | D5: it carries no authority and lives on the same display-only board |

## Alternatives considered

- **Add `busy` to the `state` enum.** Rejected: liveness and binding are orthogonal; folding them
  would hide `offline · busy` and break existing consumers of the closed `online | draining |
  offline` vocabulary.
- **Derive busy in the DSH plugin from `/runs`.** Rejected: only panel-observed sessions count, so
  cron/other-channel/CLI work and pre-restart work rotate to false `idle`.
- **Expose `bound_session`/`bound_thread` now.** Rejected for the first slice: the outcome is what
  the operator needs, and the identifiers add scope and cross-boundary exposure; they can be added
  additively later.
- **Per-worker gauges on `/metrics`.** Rejected in ADR-134: worker ids are not bounded labels.
- **A worker push stream.** Rejected: the 10 s sample is the whole contract; a busy flag does not
  justify a new stream.

## Consequences

- API-CONTRACT §5.6 gains the `activity` field, its semantics, error behavior and read-cost note;
  WORKER-MODEL §2.1 records the binding overlay and the extra bounded reads; CHANNEL-DSH §4
  records the panel rendering and the boundary note.
- `BundleRuntime::worker_board` needs access to the event store (the same way
  `metrics_fragment` receives it) to read the lineage and liveness kinds; the row shape and the
  status mapping do not change.
- Tests cover the binding-semantics matrix, offline+busy, per-row `unknown`, the row-shape drift,
  the panel helpers and the plugin's pass-through; a live deployment verifies the transitions.
- The HTTP board remains additive; no new route, error code, metrics key or event kind.

## Non-goals

- Distinguishing an in-flight model call from a parked/awaiting session, phases, progress details,
  CPU or load.
- `bound_session`/`bound_thread`, `busy_since_ms`, or job/thread titles in the board.
- History, alerts, push notifications, per-worker SSE, or multi-deployment aggregation.
- Release, interrupt, drain or spawn authority from the panel.
- Any change to the `kian workers` durable CLI view or to `list_workers` (model view).

## Slices

| Slice | Scope | Exit |
|---|---|---|
| S1 | API-CONTRACT §5.6, WORKER-MODEL §2.1; `activity` projection and store access in the bundle board path; row and predicate tests | L1 semantics matrix (live, never-started before/after queue timeout, released, failed/awaiting, offline+busy, read failure unknown), row-shape and status/code tests; L2 populated board against the real bundle host in the kian-ext tree |
| S2 | dsh-kian client helpers, badge summary/rows, inspector rows; README/AGENTS docs | `node --test` for helper and pass-through cases; no host-route change |
| S3 | live DSH window and worker transitions | `online · idle → busy → idle` observed on a real delegation, `offline · busy` on a dropped connection, tunnel outage still `workers unknown`; unverified items recorded |
