# Kian API Contract — normative (v0)

> **Status: normative.** This file is the single source of truth for Kian's inbound wire API: the
> HTTP surfaces served by `kian serve`, and the KiandProto frames spoken by `kiand`.
>
> **Authority chain.** This file wins for endpoints, JSON-RPC methods, params/results, error codes,
> SSE frame names, metrics top-level keys, the webhook status matrix and KiandProto frame shapes.
> [design/EVENT-MODEL.md](EVENT-MODEL.md) wins for event envelopes and payloads.
> [design/DESIGN.md](DESIGN.md) §5 keeps the control-plane semantics and rationale and links here
> instead of restating the wire. [docs/SPEC.md](../docs/SPEC.md) §2.4/§3 and the
> [README](../README.md) docs map link here. If code and this document disagree, reconcile them in
> the same change — a silent drift is a bug.
>
> **Scope: inbound surfaces.** What a client, operator, webhook sender or endpoint daemon can call.
> Outbound clients Kian speaks as a client — OpenAI-compatible model providers, GitHub REST, the
> Lark OpenAPI, a `dsh` child over stdio — are **not** part of this contract.
>
> **Enforcement.** `crates/kian-sdk/tests/fixtures/` pins request/response bytes per method;
> `crates/kian-cli/tests/{e2e_serve,ops_commands,webhook_receiver,iron_rule}.rs` pin behavior; and
> `crates/kian-cli/tests/docs_map.rs` pins this file's links plus the method catalog ↔ dispatch
> drift.

## 1. Surfaces

| Surface | Wire | Mount condition | Auth |
|---|---|---|---|
| Control plane | `POST /rpc` (JSON-RPC 2.0) | always | none (v0; see §2.4) |
| Job status | `GET /jobs/{run}` (JSON, §5.5) | always | none (v0; see §2.4) |
| Job status stream | `GET /jobs/{run}/events` (SSE, §5.5) | always | none (v0; see §2.4) |
| Event stream | `GET /sessions/{id}/events` (SSE) | always | none |
| Fan-in event stream | `GET /events` (SSE, §5.4) | `api.event_stream.enabled` (default true); otherwise the path 404s | none |
| Live worker board | `GET /workers` (JSON, §5.6) | only when a `superagent:` section assembled the bundle; otherwise the path 404s | none (v0; see §2.4) |
| Operational plane | `POST /ops/rpc` (JSON-RPC 2.0) | always | none |
| Metrics | `GET /metrics` (JSON) | always | none |
| Liveness | `GET /healthz` (JSON, §1.1) | always | none |
| GitHub webhook | `POST /webhooks/github` | only when a `type: github` channel is configured; otherwise the path 404s | HMAC-SHA256 |
| KiandProto | TCP, one JSON frame per line | when `endpoints:` is configured and an endpoint dials | none (v0) |

All HTTP surfaces share the `listen` address from `kian.yaml`.

### 1.1 Liveness — `GET /healthz`

The supervisor's probe. It answers from process state alone — no store read, no projection, no
token — so "the listener is serving" is observable without paying the `/metrics` derivation cost
([ADR-076](decisions/ADR-076-liveness-is-a-probe.md)).

Response (HTTP 200, always):

```json
{"ok":true,"version":"0.3.0"}
```

- `200` is the only status; there is no error body and no partial answer.
- `ok` is the only stable field. The body is additive-only (§9.2): a client must not fail on an
  extra key, and `version` is the serving binary's crate version — never a protocol version.
- Liveness only: a wedged store or an unreachable provider still answers `200`. `/metrics` stays
  the observability surface and is never a liveness signal.

## 2. Common conventions

### 2.1 Envelope

Request body (POST surfaces):

```json
{"jsonrpc":"2.0","id":<any JSON value>,"method":"<name>","params":<object|null>}
```

- `jsonrpc` must be exactly `"2.0"`.
- `id` is echoed verbatim; `null` is allowed.
- `params` defaults to `{}` when omitted. Unknown params are ignored (forward compatibility).
- A request without a `method` string, or with the wrong `jsonrpc`, is `-32600`.

Success (HTTP 200):

```json
{"jsonrpc":"2.0","id":<echoed>,"result":<object>}
```

Error (HTTP 200 — the JSON-RPC envelope is the error carrier, not the HTTP status):

```json
{"jsonrpc":"2.0","id":<echoed>,"error":{"code":<integer>,"message":"<string>"}}
```

Transport-level failures (non-JSON body, wrong content type) are rejected by the HTTP layer with a
non-200 status; they are not JSON-RPC errors. Method names are flat strings; there is no version
suffix.

### 2.2 Error-code registry

| Code | Name | Meaning | Surfaces |
|---|---|---|---|
| -32600 | invalid_request | Malformed envelope: missing `method`, or `jsonrpc` != `"2.0"` | both RPC |
| -32601 | method_not_found | Unknown method; the message lists the surface's current set | both RPC |
| -32602 | invalid_params | Missing/ill-typed required param; non-UUID `session`; non-empty params for `create_session` | both RPC |
| -32000 | internal | Server-side failure. For ops, the message may carry diagnostics (e.g. the configured mock channels) | both RPC |
| -32001 | unknown_session | No event stream / inbox row for the UUID | both RPC |
| -32002 | session_busy | An ops action requires an idle session; a drain holds it. `release_worker` also answers it for a thread still holding any unconsumed input row, whether eligible or future-ineligible, or a live command row (the message says which) | ops |
| -32003 | session_terminal | A NEW `submit`/`steer`/`queue`/deferred input row is refused because the session is terminal (completed/cancelled/rotated); an already-committed idempotent row is instead deduplicated. A new `memory_dream` range also uses this code. Archived stays `-32007` | control + ops |
| -32004 | session_idle | `recovery_budget_reset` on a session whose recovery budget was never consumed | ops |
| -32005 | memory_not_configured | `memory_dream`/`memory_rotate` on a server without a `memory:` section, or `memory_rotate` without a configured `memory.session` — a closed refusal, never a silent no-op | ops |
| -32006 | dream_range_too_large | `memory_dream` over a source range whose transcript exceeds `memory.dreamer.max_bytes_read` — refused, not truncated | ops |
| -32007 | archived | The session's online range has been archived (READ-MODEL §7, P2b); use the archive package / `session import` | both RPC + SSE |
| -32008 | worker_not_bound | `release_worker` for an unknown worker id, no live bound session, or a never-started reservation — nothing was closed | ops |
| -32009 | unknown_job_run | No admitted row and no valid job run exists for the canonical `job@slot` run id | control + job status |

Codes are append-only: existing codes never change meaning or get reused; a new failure class gets a
new documented code. The confirmation plane introduces **no** new code: its non-normal answers are
`outcome` values (`not_pending`/`expired`), and its refusals reuse `-32001`/`-32007`/`-32602`. The
budget plane likewise adds no code: its non-normal answers are `outcome` values
(`deduplicated`/`terminal`), and its refusals reuse `-32001`/`-32007`/`-32602`.

### 2.3 Values

| Field | Contract |
|---|---|
| `session` | UUID string (hyphenated, 36 chars) |
| `content` | Any JSON value except a reserved row-envelope shape — an object whose keys are exactly `{content,dream}`, `{content,spill}`, `{synthetic,content}`, `{content,memory}` or `{content,instructions}`, or the reserved control envelope `{"kian":{"type":"control",...}}` (any action), is `-32602`: those shapes are admitted only by the server's internal planes (§3.2/§4.2), never by public input. Typical use is a string or a structured message. Input semantics (synthetic markers, Inline/Spill shaping, provenance wrappers) are owned by DESIGN/EVENT-MODEL, not by this wire |
| `idempotency_key` | Optional string. Replaying it for the same session does not create a second durable row; the result reports `deduplicated: true` |
| `projection.state` | `idle \| running \| completed \| cancelled` — the event-derived states. `recoverable` is a liveness overlay (DESIGN §2.2) and `archived` has no v0 event, so neither can appear in a pure projection |
| `topic` | Optional string; JSON `null` when absent |

### 2.4 Trust boundary (v0)

- `/rpc`, `/ops/rpc`, `/metrics` and `/workers` have **no authentication or authorization** in v0. The
  deployment is the boundary: bind a private address, or put an authenticating reverse proxy in
  front.
- The GitHub webhook is the only surface intended for internet traffic; it is HMAC-authenticated and
  rate-limited (§7).
- There is no multi-tenancy: one server, one database, one trusted principal (or a proxy that
  enforces more).

## 3. Control plane — `POST /rpc`

The control plane only writes the inbox and reads projections/events (the layered iron rule,
AGENTS.md constraint 9). It never starts, steers or stops execution directly.

### 3.1 Method catalog

| Method | Params | Result |
|---|---|---|
| `create_session` | `{}` (or `null`) | `{"session":"<uuid>"}` |
| `submit` | `{"session":"<uuid>","content":<any>,"idempotency_key":"<string>"?,"defer":"off_peak"?}` | `{"deduplicated":<bool>}`; additive with `defer`: `{"deduplicated","deferred","eligible_at_ms"}` |
| `steer` | same as `submit`, without `defer` | `{"deduplicated":<bool>}` |
| `queue` | `submit` params including optional `defer` | same as `submit` |
| `interrupt` | `{"session":"<uuid>"}` | `{"outcome":"requested" \| "not_draining"}` |
| `confirm` | `{"session":"<uuid>","call_id":"<str>","decision":"approve" \| "reject","reason":"<str>"?,"requested_by":"<str>"?}` | `{"outcome":"accepted" \| "not_pending" \| "expired"}` |
| `raise_budget` | `{"session":"<uuid>","tokens":<u64>?,"wall_clock_ms":<u64>?,"reason":"<str>"?,"requested_by":"<str>"?,"idempotency_key":"<str>"?}` | `{"outcome":"accepted" \| "deduplicated" \| "terminal"}` |
| `pending` | `{"session":"<uuid>"}` | `{"pending":[{"call_id","tool","arguments","requested_at_ms","expired"}]}` |
| `projection` | `{"session":"<uuid>","since":<u64>?}` | `{"version":<u64>,"state":"<see §2.3>"}` or `{"version":<u64>,"unchanged":true}` |

### 3.2 Semantics

- `create_session` takes no params; the default agent, model slots and tools come from `kian.yaml`.
  The new session is `idle`.
- `submit` admits one durable input row before any wake fires (admit-before-wake). The result only
  reports idempotency; progress is observed on the event stream. If `(session, idempotency_key)`
  already identifies a committed row, the request is deduplicated: `deduplicated:true`, no write,
  and no terminal-state refusal. Otherwise a NEW row for a terminal session is refused `-32003`.
  A `content` that is a reserved row-envelope key set (§2.3) is refused with `-32602` before
  anything is admitted. An unknown session remains `-32001`.
- `steer` uses the same admit path and the same dedupe-before-new-row rule as `submit`, but carries
  the strippable synthetic marker; it lands at the next provider-turn safe boundary and never
  inside an in-flight provider turn.
- `queue` uses the same admit path and dedupe-before-new-row rule; the input is promoted at the next
  safe boundary and never interrupts the current turn.
- `defer` (ADR-060) is opt-in and additive. The closed value `off_peak` plans the admission
  against the configured `pricing.peak_windows`/`pricing.holidays` calendar and admits the
  durable row with a future `eligible_at`, so no drain consumes it before an off-peak instant.
  The result reports the planned instant and whether the row was actually deferred: a next off
  peak beyond `defer.max_wait_ms`, or an admit instant that is already off peak, admits
  immediately with `deferred:false` and the recorded reason says why. Deferral requires a
  configured `defer:` section; without one the request is refused `-32602` (it is never
  silently run now). A request without `defer` keeps the byte-identical result above.
  Deferred admission applies the same rule as the immediate path: an already-committed
  `(session, idempotency_key)` row is deduplicated with no write even after the session becomes
  terminal; only a NEW row is refused `-32003` when the session is terminal. `eligible_at` is a
  not-before gate, not a promise that a drain starts at that instant; `steer` never defers —
  interactive steering is never delayed.
- `interrupt` requests an abort. The intent is durable (ADR-014): whenever work may still be in
  flight the server also admits a control-envelope inbox row that the owning drain consumes into a
  `control/interrupt` event, so the intent survives a drain crash and crosses replicas.
  `requested` = an abort may be settled; `not_draining` = nothing was in flight (an honest no-op).
  An interrupted result is never reported as `completed`.
- `confirm` answers one pending ask (CONFIRMATION-MODEL §5): it validates the call against the
  durable pending set, applies the configured TTL, admits ONE reserved confirmation row under the
  derived key `confirm:<session>:<call_id>` and wakes. It writes nothing else and never touches
  execution. Outcomes: `accepted` = the row is durable and the decision takes effect on the stream;
  `not_pending` = no unanswered ask with that `call_id` (already answered — including a decision
  already recorded but not yet applied — unknown, not an ask, or the session is terminal);
  `expired` = the ask lapsed under `confirmation.ttl_ms` and a durable reject-with-`expired` row was
  admitted so the session resumes (the caller's decision was **not** applied). An archived session
  is `-32007`. A malformed `call_id`/`decision` is `-32602`.
- `raise_budget` adds to one session's lifetime token/wall-clock budget (ADR-055). It admits ONE
  reserved budget row under `idempotency_key` (caller-supplied wins, else
  `budget:<session>:<tokens>:<wall_clock_ms>:<requested_at_ms>`) and wakes; the owning drain
  consumes it into a `budget/raised` event. It writes nothing else and never touches execution, so
  there is no `requested`/`not_draining` distinction — the row is the outcome. `accepted` = the
  row is durable; `deduplicated` = an identical row already exists; `terminal` = the session is
  completed/cancelled/rotated, so nothing was admitted (no event is minted for a dead session).
  Both amounts absent or zero is `-32602`; unknown session `-32001`; archived `-32007`. Wall-clock
  raises are recorded and projected but not enforced (ADR-055 §Limits).
- `pending` is a pure read of one session's stream: the unanswered asks in call order with the TTL
  overlay computed at read time (`expired` is a liveness overlay, never persisted). Unknown session
  `-32001`, archived `-32007`.
- `projection` reads the stream and returns the pure projection state plus `version` — the last
  committed seq (`head.next_seq - 1`, READ-MODEL §3). The optional `since` (u64) carries the
  caller's last version: `since == version` returns `{"version":V,"unchanged":true}` with **no**
  state (the read costs one version check, no stream scan); any older value returns the full
  `{"version":V,"state":…}`. `since > version` is `-32602` (the client is ahead or pointed at
  another store — an explicit refusal, never a silent resync); a non-u64 `since` (including
  explicit `null`) is likewise `-32602`. A session with no events is `-32001` either way. An
  archived session (online range removed, READ-MODEL §7) is `-32007` — an explicit refusal
  naming the archive package, never an empty projection. The
  payload is always derived from one committed prefix (READ-MODEL R2: a concurrent append may
  make an answer stale, never mixed).
- Designed `job_status` is a pure read of one exact job run (READ-MODEL §4.3). `run` must be a non-empty
  canonical `job@slot` string; a missing, non-string or malformed value is `-32602`. A valid run
  returns the same `{"version","view"}` envelope as `GET /jobs/{run}`; an absent admitted row and
  absent valid job marker is `-32009 unknown_job_run`. The method writes no inbox row, event, wake
  or execution fact. A session UUID and a stream without the raw frozen job marker are not job
  runs. A malformed, duplicated or digest-mismatched marker is `-32000 internal` with an audit-safe
  detail. Archived runs remain `-32007 archived`.

### 3.3 Errors

`-32600`, `-32601`, `-32602`, `-32000`, `-32001`, `-32007`, `-32009` (§2.2).

## 4. Operational plane — `POST /ops/rpc`

The ops plane carries explicit operator actions whose effects are durable and auditable. It is
mounted outside the control-plane handler module and obeys the same iron rule.

### 4.1 Method catalog

| Method | Params | Result |
|---|---|---|
| `wake_now` | `{"session":"<uuid>"}` | `{"outcome":"started" \| "folded"}` |
| `recovery_budget_reset` | `{"session":"<uuid>","reason":"<string>"?}` | `{"seq":<u64>,"epoch":<u64>,"ts":<u64>}` |
| `mock_channel_send` | `{"channel":"<string>","topic":"<string>"?,"payload":<any>}` | `{"event_id":"<string>","channel":"<string>","topic":"<string>" \| null}` |
| `memory_rotate` | `{}` | `{"session":<uuid>,"rotated":<bool>,"predecessor":<uuid> \| null}` |
| `memory_dream` | `{"session":"<uuid>","source":"<uuid>","from_seq":<u64>,"to_seq":<u64>}` | `{"session":<uuid>,"source":<uuid>,"from_seq":<u64>,"to_seq":<u64>,"deduplicated":<bool>,"bytes_read":<u64>,"prompt_bytes":<u64>}` |
| `release_worker` | `{"worker":"<string>","reason":"<string>"?}` | `{"worker":"<string>","outcome":"released" \| "already_released","session":"<uuid>","thread_id":"<uuid>","seq":<u64>}` |

### 4.2 Semantics

- `wake_now` is advisory. `started` = no drain was in flight and one was spawned; `folded` = a
  drain was already running and the wake folded onto the in-process wake registry. A wake over an empty
  inbox is a no-op drain that exits; the session state does not change.
- `recovery_budget_reset` appends a `recovery/budget-reset` event (an explicit append — never a
  silent counter wipe) and returns its stream position. `reason` is optional and is recorded in the
  event payload.
- `mock_channel_send` requires the super-agent assembly and a configured mock channel; an unknown
  channel is `-32000` with the configured channel list in the message. The injected `event_id` is
  the subscription admit's idempotency key, so re-injecting the same id never double-admits.
- `memory_rotate` (MEMORY-MODEL §5.1, ADR-136) opens the active memory-session head.
  It requires a `memory:` section and a configured `memory.session` chain anchor
  (`-32005` otherwise; an unknown anchor is `-32001`). It walks the deterministic
  successor chain from that anchor to its tail and returns the active head: a
  non-terminal tail is returned unchanged (`rotated:false`); a terminal tail gets
  one deterministic successor created with its additive `session/created.memory`
  marker (`rotated:true`, `predecessor` = the tail). Retries and concurrent callers
  converge on the same successor; the new session starts empty and is not
  awakened. The result's `predecessor` is the returned head's previous chain segment,
  or `null` for the anchor. `memory_dream` never rotates implicitly: its terminal-target refusal
  stays `-32003`.
- `memory_dream` (MEMORY-MODEL Phase 1) requires a `memory:` section (`-32005` otherwise).
  `session` is a non-terminal memory session (a configured chain head or the
  `memory_rotate` result); `source` names the
  session whose half-open range `[from_seq, to_seq)` is consolidated. The range must satisfy
  `1 <= from_seq < to_seq <=` the source head (the source's last event seq + 1, read from the
  rebuilt stream; anything else is `-32602` — refused at admission, never a silent truncation).
  The server reads the range, refuses honestly when the rendered transcript exceeds
  `memory.dreamer.max_bytes_read` (`-32006` — never truncates), renders the deterministic dream
  prompt through `kian-memory` and admits ONE durable inbox row (the ops-plane dream envelope:
  exactly `{"content": <rendered prompt>, "dream": <trusted marker>}` — the marker carries
  source + range + scope and is set by the server, never derived from message text), under the
  idempotency key `dream:<source>:<from>:<to>`, which wakes the dreamer drain.
  The public control plane (`submit`/`steer`/`queue`) refuses this reserved envelope shape with
  `-32602` (§2.3), so only the ops plane can land a marked row — no client content can forge the
  marker (kian-94, review B-2′).
  Repeating the same range is a no-op: `deduplicated: true` — while the row is still pending via
  the inbox idempotency key, and after its `input/admitted` landed via the stream itself (the
  trusted `dream` marker carries source + range), including on a session that has since settled.
  With the memory-session chain (MEMORY-MODEL §5.1, ADR-136), a target that is a member of
  the configured chain has the check cover every segment reachable from the configured
  `memory.session` anchor, so a range already consolidated in an earlier segment stays a
  no-op on a rotated head; a target outside the chain keeps per-session idempotency. A chain
  that cannot be walked refuses the request instead of skipping the chain-wide scan.
  Dreamer routing and note provenance read the marker only: a plain `submit` whose text mimics
  the `[kian-dream: …]` prompt header is ordinary content and never routes onto the dreamer. A
  terminal memory session refuses a NEW range (`-32003`); a dream settles its memory session
  (notes land, then the end write), so a new range goes on a rotated head obtained from
  `memory_rotate`. An unknown
  `session` is `-32001`; an unknown or empty `source` range is `-32001` / `-32602`.
- `release_worker` (ADR-035) closes the live thread bound to one worker id and thereby frees the
  1:1 slot. The server resolves the binding from the committed streams (the caller never supplies a
  session id) and requires all of: the owner's projection is `idle`, its last event is
  `session/ended{interrupted|failed}`, its inbox has no unconsumed row (eligible or
  future-ineligible), no drain holds it, and the
  worker's durable queue has no `pending`/`inflight` row. It then appends one atomic
  `drain/claimed` + `session/ended{cancelled}` batch (claim epoch, one transaction) — the end
  payload carries the additive `released` object (`worker`, `thread`, `by`, `reason`) —
  and answers `released` with the end's `seq`. A thread that is already terminal answers
  `already_released` (idempotent; `seq` is the existing terminal end's). A running/recoverable
  owner, an owner still holding any unconsumed inbox input (eligible or future-ineligible), and a
  worker still owing a `pending`/
  `inflight` command row are all refused with `-32002` (the message says which; a claim lost to a
  live lease is the same retryable code); an unknown id, no live binding, or a never-started
  reservation is `-32008`. It never rebinds, reroutes or moves a command, and never touches a
  running drain.

### 4.3 Errors

`-32600`, `-32601`, `-32602`, `-32000`, `-32001`, `-32002`, `-32003`, `-32004`, `-32005`,
`-32006`, `-32008` (§2.2).

## 5. Event stream — `GET /sessions/{id}/events`

Server-sent events over `text/event-stream`. This is a bounded audit/observability view of one
session's durable stream, resumable per connection via `Last-Event-ID` (READ-MODEL §4.1).

### 5.1 Frames

| Frame | `data` | Meaning |
|---|---|---|
| `event: kian` | One event JSON envelope (EVENT-MODEL §1) | One store event, emitted in strictly increasing `seq` order |
| `event: done` | `ended` | The stream is closing; sent after the first `session/ended` event observed |
| `event: error` | The error message (plain text) | The stream is closing due to a read failure or unknown session |

- Every `event: kian` frame carries `id: <seq>` (READ-MODEL §4.1) — the value to send back as
  `Last-Event-ID` on reconnect.
- The stream is interval-polled server-side; the cadence is `sse.poll_interval_ms` (default 100 ms).
  Polling cadence is not part of the contract — clients must not derive ordering or timing from it.
  Each poll is a tail-only read of the new events (O(new events), never a full-history rebuild).
- Implementations may emit SSE comment keep-alives; clients must ignore comment lines.
- The path `id` must be a UUID; a malformed id is an HTTP 400 with a plain-text body (not a JSON-RPC
  envelope).

### 5.2 Termination and resumption

The stream closes after the first `session/ended` event, whatever its reason. Terminal ends
(`completed`, `cancelled`, `rotated`) freeze the projection. An `interrupted`/`failed`/`awaiting_input`/`awaiting_budget` end is
state-preserving (`running → idle`), so a resumed session appends later events; those are observed
on a **new connection**.

Resumption (READ-MODEL §4.1): a reconnect may send `Last-Event-ID: <seq>`; the server resumes at
`seq + 1` and never re-emits frames at or before the resume point on that connection. A resume id
that is ahead of the durable head, not a number, or inside an archived range is one explicit
`event: error` frame followed by close — never a silent restart or truncation. A terminal stream
replays its remaining events and closes with `done`; a connection resumed at the terminal head
emits `done` immediately.

### 5.3 Planned: read-model surface (READ-MODEL P3)

> Planned additive surface. Each item lands with the READ-MODEL phase that implements it; until
> then v0 behavior above is normative and nothing here is callable. Semantics are owned by
> [READ-MODEL.md](READ-MODEL.md); this file only fixes wire shapes. The P0 items (projection
> `version`/`since`/`unchanged`, SSE `id:` + `Last-Event-ID` resume) have landed and are normative
> in §3.1/§3.2 and §5.1/§5.2 above. The P2b item (`-32007 archived`) has landed too and is
> normative in §2.2. The P3 fan-in stream has landed and is normative in §5.4.

- ~~Planned fan-in (P3, OSS)~~ — **landed**: `GET /events?sessions=<uuid,...>[&kinds=<kind,...>]`
  is normative in §5.4 (tail-only, explicit allowlist ≤ 64, `id: <uuid>:<seq>`, no wildcard,
  HTTP 400 on malformed/over-cap, one `event: error` per unknown listed session then continue).
- ~~Planned error code (P2b, append-only registry): `-32005 archived`~~ — **landed as
  `-32007 archived`** (§2.2): the memory surface had already taken `-32005`/`-32006`,
  and the registry is append-only, so `archived` is the next free code. Every read of an
  archived session (`projection`, the SSE stream) answers `-32007` / one `event: error` frame
  with package guidance — never `unknown_session`, never a silent truncation.
- Planned metrics (additive): the `event_stream` object (`subscribers`, `sessions_watched`,
  `events_sent`) has landed (§6); the `read` object (`unchanged`, `delta_reads`, `resync`,
  `full_scans`) remains planned.
- Designed job status: `GET /jobs/{run}`, `job_status`, and the one-snapshot
  `GET /jobs/{run}/events` stream are normative in §5.5 once their ADR is implemented.

### 5.4 Fan-in event stream — `GET /events` (READ-MODEL P3, normative)

> Change class: **additive** (§9.2) — a new path, a new metrics key, a new SDK frame variant;
> no existing surface, frame or code changed.

Server-sent events over `text/event-stream`: the explicit-allowlist multi-session tail stream
(READ-MODEL §4.2). Mounted iff `api.event_stream.enabled` (default `true`); a disabled server
mounts no route and the path 404s. Same v0 trust boundary as §2.4 — no authn/authz, the
deployment is the boundary, and the allowlist is **explicit session ids only**.

**Request.** `GET /events?sessions=<uuid,...>[&kinds=<kind,...>]`

| Parameter | Contract |
|---|---|
| `sessions` | Required, exactly once. Comma-separated explicit session uuids — the allowlist. 1–64 entries (counted before dedup; duplicates collapse). **No wildcard** in OSS: `*` is refused by name, and a principal-scoped wildcard would be a hosted-layer additive extension |
| `kinds` | Optional, exactly once. Comma-separated event kinds (the EVENT-MODEL §3 catalog); unknown kind or empty token is malformed. Absent = every kind |
| other keys | Ignored (forward compatibility, the §2.1 posture) |
| `Last-Event-ID` | Ignored — P3 v0 is tail-only; per-session resume stays on §5.1/§5.2 |

Malformed (missing/repeated `sessions`, a non-UUID id, an empty entry, over-cap, malformed
`kinds`) is **HTTP 400** with a plain-text body (not a JSON-RPC envelope — the same posture as a
malformed path id in §5.1).

**Frames.**

| Frame | `id` | `data` | Meaning |
|---|---|---|---|
| `event: kian` | `<session-uuid>:<seq>` | One event JSON envelope (EVENT-MODEL §1) | One event of one watched session |
| `event: error` | — | The error message, naming the session | One listed session failed (unknown, archived, unreadable); it is dropped and the stream continues with the others |

- Tail-only: the connection starts at each listed session's current head (one version query per
  session) — pre-connect events are never replayed and never scanned.
- No ordering across sessions is implied or promised. Per session, `seq` is strictly increasing
  on the connection (the compound id carries the position).
- Polling uses the §5.1 cadence (`sse.poll_interval_ms`); each poll reads only the bounded
  tails — per-poll work is O(new events), never O(history).
- A watched session that ends is delivered through its `session/ended` event (subject to the
  kind filter) and then dropped — its stream is frozen. The stream closes when every listed
  session has ended or errored. There is no `done` frame; that is a per-session concept.
- Backpressure is bounded: one poll cycle emits at most a fixed batch of frames (512) before
  yielding, and a consumer that stops reading suspends the poll loop outright — the server never
  buffers unbounded data on a slow consumer's behalf.

### 5.5 Job status — `GET /jobs/{run}`, `job_status` and `GET /jobs/{run}/events` (READ-MODEL §4.3, landed)

> Change class: **additive** (§9.2) — a new path, one JSON-RPC method, one SSE frame name and one
> error code; no existing surface changes.

> **Landed.** [ADR-088](decisions/ADR-088-job-status-serving-surface.md) is accepted and this wire
> is the implemented contract.

These surfaces serve the exact `RunView` and committed-prefix version defined by
[READ-MODEL](READ-MODEL.md) §4.3 and [JOB-MODEL](JOB-MODEL.md) §15.

**Status request.** `GET /jobs/{run}`. `{run}` is percent-decoded exactly once and must be the
canonical `job@slot` run id. A decoded token that is empty, malformed, non-canonical or ambiguous
is HTTP 400 with `{"error":{"code":-32602,"message":"invalid_params"}}`. A valid absent run is
HTTP 404 with `{"error":{"code":-32009,"message":"unknown_job_run"}}`. An archived run is HTTP 410
with `{"error":{"code":-32007,"message":"archived"}}`; an internal/malformed-marker refusal is HTTP
500 with `-32000 internal`. Success is HTTP 200, `application/json`, with:

```json
{"version":<u64>,"view":<RunView>}
```

`RunView` has no web-specific fields. The response is derived from exactly events `1..version`, or
from the durable first input row when `version` is `0`. A concurrent append may make it stale but
does not mix prefixes. The view carries the job cost estimate defined by JOB-MODEL §15.1; there is
no separate cost route or SDK frame, and `/metrics` job labels remain bounded to `action` and
`outcome` without job, step or run ids.

**JSON-RPC status method.** `job_status` is mounted on `POST /rpc` with the same implementation
phase:

| Method | Params | Result |
|---|---|---|
| `job_status` | `{"run":"<job@slot>"}` | `{"version":<u64>,"view":<RunView>}` |

A missing, non-string or malformed `run` is `-32602`; an absent valid run is `-32009`; archived is
`-32007`; a malformed, duplicated or digest-mismatched marker is `-32000`. The method is a pure
read: it writes no inbox row, event, wake or execution fact.

**Status stream.** `GET /jobs/{run}/events` returns `text/event-stream`. It performs one status read
and emits exactly:

| Frame | `data` | Meaning |
|---|---|---|
| `event: status` | `{"version":<u64>,"view":<RunView>}` | The one committed status snapshot |
| `event: done` | `ended` | The stream closes after the snapshot |

It emits no `event: kian`, does not poll, does not inspect process liveness or worker catalogs, and
does not accept `Last-Event-ID`. A request refusal emits one `event: error` whose data is
`{"code":<integer>,"message":<string>}` using the GET mappings above, then closes. A reconnect is a
fresh read.

### 5.6 Live worker board — `GET /workers` (WORKER-MODEL §2.1, landed)

> Change class: **additive** (§9.2) — one new path, one new `BundleRuntime` method and the
> additive `activity` row field; no existing method, status or field meaning changes. Decisions:
> [ADR-134](decisions/ADR-134-worker-live-read-surface.md),
> [ADR-139](decisions/ADR-139-worker-activity-on-live-board.md).

Read-only snapshot of the serving process's live worker membership and worker activity. The route
is always present so its absence answer is readable: without an assembled capability bundle
(`superagent:`) it answers 404 `worker_board_unavailable` rather than a mistyped-path 404. It
writes no inbox row, event, wake or execution fact, and adds no metrics key. Its durable reads
are the registry projection below plus a bounded binding projection over committed streams.

| Status | Code | Meaning |
|---|---|---|
| 200 | — | The sampled board (body below) |
| 404 | `worker_board_unavailable` | This server mounts no capability bundle, so it has no board |
| 503 | `worker_board_unconfigured` | The bundle assembled but configures neither `endpoints:` nor `workers:` — an empty board would read as a real zero |
| 500 | `worker_board_unreadable` | The durable registry read failed; the live directory alone would be a partial union |

Response (HTTP 200, `application/json`):

```json
{"view":"live","now_ms":1796473571310,"offline_after_ms":90000,
 "workers":[{"id":"mac-mini","state":"online","activity":"busy","last_seen_ms":1796473571290,
   "protocol_version":7,"description":"macOS worker","capabilities":["exec"],
   "agents":[{"name":"dsh"}],"declaration_stale":false}]}
```

- `workers` has one row per known id: the union of the durable registry rows and the live
  directory, deduplicated by id. `now_ms` is the server clock at the sample; `offline_after_ms`
  is `workers.offline_after_ms` (30 000 when the bundle carries no `workers:` section, matching
  the CLI fallback).
- `state` is the membership predicate of WORKER-MODEL §2 evaluated at `now_ms`
  (`online | draining | offline`). A registry-only id is `offline`; after a serve restart every
  id is `offline` until it re-registers.
- `activity` is the binding overlay (`busy | idle | unknown`, ADR-139), orthogonal to `state`:
  `busy` means at least one live bound worker session holds the worker, or a never-started
  reservation is still inside its per-id queue timeout; `idle` means no live binding holds it;
  `unknown` means the binding projection could not be read for this row. `failed`/`interrupted`/
  `awaiting_input`/`awaiting_budget` still hold the worker (`busy`); `completed`/`cancelled`/
  `rotated` release it (`idle`). An offline worker with a live bound session is `offline` +
  `busy`. Display-only, never authority.
- `last_seen_ms`, `protocol_version`, `description`, `capabilities` and `agents` come from the
  live accepted declaration when a member exists and from the durable registry display cache
  otherwise; `declaration_stale` is `true` for the latter. `protocol_version` and `description`
  are `null` until a worker declares them (a static pin never does).
- The row shape is the `kian workers --json` row shape **minus** `bound_session`/`bound_thread`:
  those two identifiers stay CLI/`list_workers` only; the board carries only the boolean-like
  `activity` outcome of the same binding projection.
- The body is additive-only (§9.2) and `view` names the shape; a client must not fail on an extra
  key.
- This is a display overlay, never authority: admission, routing, busy checks and release
  eligibility read the live directory in-process and never this response.
- Cost per request is one indexed `endpoint_registry` read (O(members), the same read
  `list_workers` does), one indexed `thread/started` kind read per stream for the binding lineage,
  and the bounded liveness-kind reads for candidate worker sessions — never a stream replay, so it
  is bounded by stream count rather than store bytes. No cache; a 10 s panel poll is the intended
  rate. If a measured deployment exceeds that budget, a serve-process derived cache may be added
  without changing the row shape.
- A failed liveness read for one candidate marks that row `activity: "unknown"`; it is never
  reported as `idle` and does not fail the board. A failed registry read still answers 500
  `worker_board_unreadable`.

## 6. Metrics — `GET /metrics`

Read-only JSON snapshot. HTTP 200, `application/json`.

| Key | Type | Contents |
|---|---|---|
| `engine` | object | In-memory engine counters (drain depth, drains started, state transitions, wakes…) — reset with the process |
| `pending_wake_depth` | integer | In-process pending wake registry depth |
| `cache` | object | Prefix-cache stability report derived from the durable stream; a store error surfaces as `{"error": "<message>"}`, an unavailable projection as `{"degraded": "views_unavailable", ...}` |
| `usage` | object | Provider token-usage aggregate projected from `turn/end`, with the same degraded/error spellings as `cache`; the provider's own numbers, no pricing or normalization. Nested counters are additive: the cache-miss count is always reported (an explicit miss spelling wins; otherwise it is derived from the hit spelling's billing convention, and with no cache spelling all input is miss), and the CLI derives a hit rate at render. Pricing is a separate CLI projection over a config book and never appears here |
| `superagent` | object or `null` | Bundle counters (evidence, subscription, channel, watchdog, batching); `channels.<type>.<name>` publishes each **in-tree** adapter's receive pause (`paused`, `paused_reason`), because a paused loop emits no event to project. An extension-contributed transport (lark, WeChat, iMessage — ADR-100/101/102/103) publishes no nested key here: it owns its own loop and observability. `null` when no `superagent:` section assembled |
| `jobs` | object | Job-run and step-attempt projections over committed verdicts; present even when no `superagent:` section assembled. `job_runs_total` is keyed by run `outcome` (`succeeded`, `unverified`, `failed`, `cancelled`); `job_step_attempts_total` is keyed by step `action` (`agent`, `deliver`) and step-attempt `outcome`. `truncated` is `true` when a bounded projection read hit its scan bound |
| `memory` | object or `null` | Counters of the memory assembly: dream counters (dreams, read/parse/append failures, notes appended/deduped) and, when `memory.session` is configured (P2), the injection counters `injected_sessions`/`injected_items`/`injected_bytes`/`injected_truncations`/`injected_skips`; `null` when no `memory:` section assembled |
| `event_stream` | object | Fan-in `GET /events` gauges (READ-MODEL §4.2, §5.4): `subscribers` and `sessions_watched` (live gauges) plus `events_sent` (monotonic counter) — process-local, reset with the process |

The eight top-level keys are stable; nested counters are additive. Consumers must ignore unknown
keys and unknown nested fields. `engine` and `pending_wake_depth` are process-local, while `cache`
and `usage` are pure projections over durable events — a restart resets the former and not the
latter. `event_stream` is process-local like `engine`.

The exported job metric names are `job_runs_total{outcome}` and
`job_step_attempts_total{action,outcome}`. They are emitted from committed run and step verdicts,
are observability only, and are never truth. They carry no job-id or run-id label.

`cache` and `usage` are the two keys whose derivation is proportional to the store's byte size, so
neither is ever computed inline on a plain scrape. They are served from the fresh read-model views
(READ-MODEL §6) when those publish them; otherwise the key answers
`{"degraded": "views_unavailable", "hint": ...}`. The honest full-scan fold is reachable only by
asking for it with `?full=1`, which is an operator gesture (it reads the whole event log), never a
monitor's. A degraded key means "not measurable from a projection right now" — consumers must not
read it as zero, and a zero-valued `cache`/`usage` still means a real, derivable zero.

## 7. GitHub webhook — `POST /webhooks/github`

Mounted only when at least one `type: github` channel is configured; otherwise the path 404s. This
is the only inbound surface meant for the public internet, so nothing is parsed before its bytes are
authenticated.

### 7.1 Required headers

| Header | Meaning |
|---|---|
| `X-GitHub-Event` | The event type (e.g. `issues`, `issue_comment`, `push`) |
| `X-GitHub-Delivery` | The delivery id; it becomes the channel event id (the durable dedupe key) |
| `X-Hub-Signature-256` | `sha256=<hex>` HMAC-SHA256 over the raw body |
| `Content-Type` | Must be `application/json` |

The secret comes from `KIAN_GITHUB_WEBHOOK_SECRET` (environment only) and is fail-closed at
assembly.

### 7.2 Verification order (normative)

1. Content-type gate → `415`.
2. Body-size cap (`webhook.max_body_bytes`, default 1 MiB) → `413`. Enforced before any signature
   work.
3. HMAC-SHA256 over the raw body, constant-time compare → `401` on missing/invalid signature.
4. Per-source token bucket (`webhook.rate_capacity`, default 60; `rate_refill_per_second`, default
   2) → `429`.
5. Required headers and JSON parse (now authenticated) → `400`.
6. Hand-off to the subscription pipeline → `200` or `500`.

A rejection at any step produces no event and no row, plus an audit log line. The rate limiter is
per-process and per-source (v0 honest bound: a multi-replica deployment has N buckets, one per
replica).

### 7.3 Status matrix

| Status | Meaning | Body |
|---|---|---|
| 200 | Verified delivery accepted | `{"surfaced":<count>}` |
| 400 | Missing `X-GitHub-Event` / `X-GitHub-Delivery`, or the authenticated body is not valid JSON | `{"error":{"status":400,"message":"<reason>"}}` |
| 401 | Missing or invalid `X-Hub-Signature-256` | `{"error":{"status":401,"message":"<reason>"}}` |
| 413 | Body exceeds the configured cap | HTTP-layer rejection (the JSON error envelope is not guaranteed) |
| 415 | Content type is not `application/json` | `{"error":{"status":415,"message":"<reason>"}}` |
| 429 | Rate limit exceeded | `{"error":{"status":429,"message":"<reason>"}}` |
| 500 | Verified delivery could not be handed to the subscription pipeline | `{"error":{"status":500,"message":"<reason>"}}` |

### 7.4 Success and dedupe

`{"surfaced": n}` is the number of channel events surfaced downstream. `0` is a successful, honest
drop (duplicate delivery id, unsupported/filtered event type, or a repository outside the mapping
table). Delivery-id dedupe is downstream, keyed `chan:<channel>:<event_id>` (the Router route
additionally spans sessions, [ADR-081](decisions/ADR-081-channel-dedupe-across-session-incarnations.md))
— the webhook route itself does not keep a delivery table.

## 8. KiandProto v7 — BYOM endpoint protocol

Transport: TCP, one JSON object per line (UTF-8, no framing header). One bidirectional stream carries
the whole conversation. Since v1 there are **two dial directions** over the same framing (v6 keeps
both; v2 added the filesystem command pair, [ADR-023](decisions/ADR-023-worker-fs-tools.md), v3 added
the optional worker capability declaration,
[ADR-032](decisions/ADR-032-worker-declared-capabilities.md), v4 added the worker-declared local
agent list and the agent command pair,
[ADR-125](decisions/ADR-125-worker-delegated-local-agents.md), v5 adds the agent resume handle,
queue priority, incremental progress and usage reporting,
[ADR-128](decisions/ADR-128-worker-agent-bounds-progress-resume.md), v6 adds the agent cancel
frame, [ADR-130](decisions/ADR-130-interrupting-a-worker-agent-run.md), and v7 adds the worker
policy refusal, [ADR-132](decisions/ADR-132-worker-run-policy-gate.md)):

| Path | Who dials | Handshake | Use |
|---|---|---|---|
| **worker-dial** (v7) | the worker (`kiand --register-to`) | worker → `register`; server → `welcome` or `rejected` | dynamic membership ([WORKER-MODEL](WORKER-MODEL.md) §2) |
| **server-dial** (legacy) | the server (`kian-exec`), per the `endpoints:` config | endpoint → `hello`; server → `welcome` | static pinned workers |

After a successful handshake both paths carry the same steady-state frames
(`command`/`result`, `fs_command`/`fs_result`, `agent_command`/`agent_cancel`/`agent_result`,
`agent_progress`, `ping`/`heartbeat`/`bye`) on that one connection; a worker-dial connection
*is* the command route for that worker id.

Every frame is one line of at most `MAX_FRAME_BYTES = 8 MiB`; a longer line is refused before
decode on both halves and closes the connection with one audit line, so a legal 1 MiB agent answer
fits with headroom and an oversized or hostile line cannot grow memory
([ADR-128](decisions/ADR-128-worker-agent-bounds-progress-resume.md), T1).

`PROTOCOL_VERSION = 7`, declared independently by both halves (`kian-exec` and `kian-endpoint`) and
pinned by their own golden tests. A wire change updates both crates' goldens and bumps
`PROTOCOL_VERSION` in both, in the same commit.

### 8.1 Handshake — worker-dial (register mode, v7)

1. The server opens a **private** registration listener (`workers.listen` in `kian.yaml`;
   loopback/RFC1918/CGNAT/IPv6-ULA; a public or wildcard bind refuses startup unless
   `workers.allow_public: true`). The listener refuses to start when a configured env-only token
   variable (the shared `workers.token_env` or any `workers.tokens` entry) is absent or blank —
   fail-closed ([WORKER-MODEL](WORKER-MODEL.md) §6; enrollment is ADR-031 and config-only).
2. Worker → server: `register` — **exactly one, and the first decodable frame** on the connection.
   No `register` within the 10 s deadline, a second `register`, or any other first frame closes the
   connection immediately with one `protocol` audit line; there is no half-registered state.
3. Server → worker: `welcome` (carries `v` and the server-directed heartbeat cadence
   `heartbeat_ms = max(1, offline_after_ms / 3)`; the worker honours the server value over its own
   `--heartbeat-ms`), **or** `rejected` and the connection closes.
4. Steady state: the server may send `ping` (answered with `heartbeat`); the worker sends
   `heartbeat` on cadence; `bye` from either side is a graceful close; the server treats transport
   loss as liveness loss, not as a command outcome.

**Auth.** The `register` token is compared **constant-time**; the token value never appears in
config, argv, logs, events, error text or `/metrics` (it travels in a redacting type). Failed auth
is bounded twice: one attempt per connection (the server closes after a refusal, never re-prompts)
and a per-peer-address window — after 5 refusals in 60 s, further connections from that address are
closed without reading a frame. An id listed in `workers.tokens` is checked only against its own
token; with `workers.enrolled_only` an unlisted id is refused. Otherwise a **shared** token admits
any id ([WORKER-MODEL](WORKER-MODEL.md) §6 records the narrowed limitation; mTLS is the planned
fix).

**Duplicate id.** A newer authenticated `register` for a live dynamic id **replaces** the incumbent:
serialized per id, the old connection is closed (server `bye` first), the route is swapped, the
connection generation increments, one `replaced` audit line; the old connection's outstanding
commands re-drive on the new route by the ordinary queue rule. A registration whose id matches a
static `endpoints[].id` is refused `duplicate_static` — the static entry is the pin.

**Identity and description shape.** `endpoint_id`: 1–200 bytes after trim, no control characters
(the worker validates the same rule at startup and refuses to boot, so a malformed id never reaches
the wire; the server re-checks — a violation answers `id_conflict`). `description` (optional):
non-empty after trim, ≤200 chars, no control characters — a violation is **dropped with one audit
line and the registration still succeeds** (the id is what matters; it never fails the handshake
and never reaches a model). `capabilities` (v3, optional): each name is lowercase
`[a-z0-9._-]`, 1–64 bytes; at most 16, unique. The worker validates its own list at startup and
refuses to boot on an invalid entry; the server re-sanitizes (trim, drop invalid/duplicate/
over-limit) **with one audit line and the registration still succeeds** — a bad declaration never
fails the handshake and never grants authority. `agents` (v4, optional): an ordered array of
`{"name":<string>,"version":<string>}` where `name` is one of the closed set
`codex | claude | dsh | hermes | kimi | pi` (≤16 bytes, unique) and `version` is the adapter's sanitized
`--version` line (≤64 bytes); at most 8 entries; omitted when empty. The worker declares only
adapters whose startup probe succeeded, so the list is evidence of a successful probe at registration
time — never authority and never a live guarantee. The server re-sanitizes (trim, drop unknown names,
duplicates, over-limit entries and malformed versions) **with one audit line**, and the registration
still succeeds. `max_concurrent == 0` clamps to 1 with a `warn`.

### 8.2 Handshake — server-dial (legacy static endpoints, `hello` at v7)

Unchanged shape: endpoint → `hello {v, endpoint_id, max_concurrent}`; server → `welcome`. The
`hello`/`welcome` frames name the protocol revision `v`; the `register` frame names it `version` —
a locked asymmetry, frozen by the v3 goldens (a rename is a wire break).

### 8.3 Frames

Server → worker/endpoint:

| `type` | Fields |
|---|---|
| `welcome` | `v` (protocol version), `heartbeat_ms` (optional; serializes `null` when absent — no `skip_serializing_if`) |
| `command` | `id` (command UUID), `cmd` (`ExecCommand`) |
| `fs_command` (v2) | `id` (command UUID), `cmd` (`FsCommand`) |
| `agent_command` (v4, widened v5) | `id` (command UUID), `cmd` (`AgentCommand`) |
| `agent_cancel` (v6) | `id` (command UUID); stop that in-flight agent run ([ADR-130](decisions/ADR-130-interrupting-a-worker-agent-run.md)) |
| `ping` | — |
| `bye` | — |
| `rejected` (v2) | `reason`, `detail` (optional; omitted — not `null` — when absent) |

Endpoint/worker → server:

| `type` | Fields |
|---|---|
| `hello` | `v`, `endpoint_id`, `max_concurrent` |
| `register` (v4) | `endpoint_id`, `description` (optional; omitted when absent), `token`, `version`, `max_concurrent`, `capabilities` (optional; omitted when empty; ≤16 unique names), `agents` (optional; omitted when empty; ≤8 declared adapters) |
| `heartbeat` | `endpoint_id`, `ts_ms`, `inflight` |
| `agent_progress` (v5) | `id` (command UUID), `seq` (strictly increasing per command), `phase` (`start`/`output`/`tool`/`end`), `text` (at most 4 KiB after truncation), `at_ms` |
| `result` | `id` (command UUID), plus exactly one of `result` (`ExecResult`) or `error` (`CommandError`) |
| `fs_result` (v2) | `id` (command UUID), plus exactly one of `result` (`FsResult`) or `error` (`CommandError`) |
| `agent_result` (v4, widened v5/v6/v7) | `id` (command UUID), plus exactly one of `result` (`AgentResult`) or `error` (`CommandError`) |
| `bye` (v2) | — |

`ExecCommand`: `{"argv":[<string>...],"env":{<string>:<string>},"cwd":<string>|null,"timeout_ms":<u64>|null}`.

`ExecResult`: `{"exit_code":<i32>|null,"stdout":"<string>","stderr":"<string>","timed_out":<bool>,"redactions":[...]}`;
`redactions` is additive and omitted when empty.

`CommandError`: `{"code":"spawn"|"timeout"|"io","message":"<string>"}`.

`FsCommand` (v2, ADR-023): one tagged object —
`{"kind":"fs_list","path":"<string>"}`, `{"kind":"fs_read","path":"<string>"}`, or
`{"kind":"fs_write","path":"<string>","content":"<string>"}`. Paths are non-empty and never contain
`..`; the worker resolves them under its `--workspace-root` (default: its working directory) and
re-checks the rule. Read and write bodies are bounded at 1 MiB each; a larger body is a typed
`io` error, never a truncation.

`FsResult`: `{"kind":"fs_list","entries":[...]}`, `{"kind":"fs_read","content":"<string>"}` or
`{"kind":"fs_write","written":true}` — the exact local built-in tool result shapes. The server maps
a failure onto the same honest `{"error": …}` tool result the local tools produce.

`AgentCommand` (v4, widened at v5 by [ADR-128](decisions/ADR-128-worker-agent-bounds-progress-resume.md)):
`{"agent":"codex"|"claude"|"dsh"|"hermes"|"kimi"|"pi","prompt":"<string>","cwd":<string>|null,"timeout_ms":<u64>|null}`, plus the optional `"session_id":<string>` and `"priority":<integer>` members.
`prompt` is bounded at 256 KiB and refused by the server before a queue row exists; `cwd` is
non-empty and never contains `..` (the §WORKER-MODEL 6 rule: a lexical guard, not a sandbox);
`timeout_ms` is the worker's kill bound, clamped to 1 000…21 600 000 with `agents.timeout_ms`
(1 800 000) as the default. `session_id` is an opaque worker-owned resume handle of at most 128
bytes with no control characters; it is omitted (a null is read as absent) for a fresh CLI session, and the server
never interprets it beyond that byte bound and never routes by it. `priority` is an optional integer
in `[-100, 100]`, omitted at 0; only `agent_start` sets it, it orders the durable queue row and
never preempts a running command or changes a lease. The frame carries **no** argv, environment,
model or flag: launch policy is the worker's adapter table.

`AgentResult` (v4, widened at v5, v6 and v7):
`{"text":"<string>","exit_code":<i32>|null,"timed_out":<bool>,"stderr_tail":<string>|null,"text_truncated":<bool>,"partial":<bool>,"cancelled":<bool>}`, plus the optional `"session_id":<string>`, `"usage":<Usage>` and `"refused":{"code":<string>,"message":<string>}` members.
`text` is the adapter's final answer, truncated at 1 MiB with `text_truncated: true`; `stderr_tail`
keeps at most the last 4 KiB of the CLI's stderr; `exit_code` is `null` exactly when the process did
not exit normally (kill bound reached, spawn failed after the frame was accepted). `session_id` is
the adapter's own resume handle, present iff the CLI emitted one; a resumed run is a new command on
the same worker, never a session migration. `partial` is true iff the run was killed at its bound or cancelled and
`text` is what had arrived; a timed-out or cancelled run with no text reports `partial: false`.
`cancelled` (v6) is true iff an `agent_cancel` frame stopped this run; `exit_code` is then `null`,
`timed_out` is `false` and `stderr_tail` is omitted — a cancelled run is its own outcome, never a
failure and never a timeout ([ADR-130](decisions/ADR-130-interrupting-a-worker-agent-run.md)). `usage` is omitted
when the CLI reports none (kimi), and a null usage is not a zero. A run that failed to spawn answers
`error{code:"spawn"}` instead of a result.

`refused` (v7) is present iff the worker's static run policy declined the command before spawning
anything ([ADR-132](decisions/ADR-132-worker-run-policy-gate.md)). `code` is closed —
`agent_not_allowed`, `cwd_missing`, `cwd_outside_roots`, `timeout_above_policy` — and `message` is
the worker's own explanation. A refusal is a settled result, not an adapter failure: `text` is
empty, `exit_code` and `stderr_tail` are `null`, `timed_out`, `partial` and `cancelled` are
`false`, and `session_id` and `usage` are omitted. The same command re-dispatched to the same
worker answers the same refusal — the tool layer reports it as an error with a hint, never as an
empty success.

`Usage` (v5, every member optional):
`{"input_tokens":<u64>,"output_tokens":<u64>,"cache_read_tokens":<u64>,"cache_write_tokens":<u64>,"reasoning_tokens":<u64>,"total_tokens":<u64>,"cost_usd":<number>,"model":"<string>","provider":"<string>"}`.
A present usage object carries at least one member; absent fields mean "not observed", never zero.

`agent_progress` (v5, ADR-128) is best-effort operational telemetry: `seq` is strictly increasing
per command, `text` is truncated at 4 KiB, and the frame is never replayed, never recorded in the
endpoint result cache, and never settles a row — the final `agent_result` is the only settlement. It
is not a session event and never becomes model-visible context. The server stores the last accepted
object per async job (redacted with the assembled `SecretRedactor`) and serves it through
`agent_status`. `agent_status`'s optional `wait_ms` (0..30000) long-polls that row and returns
early when the job status or stored progress object changes; the progress frames themselves remain
out-of-band telemetry, while the explicit `agent_status` tool result is ordinary model context and
is recorded in the worker's session stream.

**v2 reason set (closed — no fallback, no `#[serde(other)]`)**, with the worker-side reaction each
refusal demands:

| `reason` | Trigger | Worker reaction |
|---|---|---|
| `version_mismatch` | announced revision ≠ `PROTOCOL_VERSION` | **terminal**: log once with actionable text, exit non-zero; never a retry loop |
| `bad_token` | token missing/blank/mismatched (constant-time) | **terminal**: log once naming the `token_env` variable, exit non-zero |
| `duplicate_static` | id matches a static `endpoints[].id` | **terminal**: log naming the static pin |
| `id_conflict` | per-id registration slot held past the wait bound, or a malformed `endpoint_id` | retryable with bounded backoff |
| `disabled` | server not admitting members (shutdown/drain) | retryable with bounded backoff |

`rejected.detail` is generated from fixed templates that interpolate **only** the `endpoint_id` and
protocol version numbers — never a token, never a worker-supplied description.

Worker reconnect policy (register mode): bounded backoff, 500 ms ×2 up to a 30 s cap, unbounded
attempts while the process lives; transport refusal/EOF is retryable. `SIGTERM`/`SIGINT` ⇒ finish
in-flight commands, send `bye`, exit 0. Audit lines carry the id and peer address only.

### 8.4 Delivery semantics

The queue is server-side and durable; delivery is at-least-once with command-id correlation/dedupe
([ADR-007](decisions/ADR-007-kiand-delivery-semantics.md)). Since v1 (unchanged through v4) dispatch is **queue-first by
worker id**: a command enqueues durably even with no live route (a registered worker's route appears
and disappears at runtime) and parks `pending` until a route appears or the `queue_timeout` abandons
it honestly; there is no cross-worker dispatch. At-least-once re-drive is **bounded** (ADR-033):
an endpoint may see the same command id at most `1 + workers.queue_max_redrives` times, after which
the row converges to the terminal `abandoned` without a further frame — a command whose own side
effect destroys the ack path (restarting the server or the worker) can therefore be received but
never replayed forever. A re-dispatch is additionally postponed by
`workers.queue_redrive_grace_ms` when the row was dispatched more recently than the grace, and the
endpoint answers a repeated command id from its recorded result instead of executing it again
([ADR-037](decisions/ADR-037-endpoint-result-dedupe.md)) — the frames are unchanged, so a cached
answer is byte-identical to a fresh one. An `agent_start` row may carry a priority: claims take
higher priority first, then `created_at`, and priority never preempts a running command, changes a
lease, or escapes the row's other bounds. `agent_progress` frames are best-effort telemetry outside
that machinery: losing them never changes a result or forces a re-drive, and a result alone settles
the row. That semantics lives in [WORKER-MODEL](WORKER-MODEL.md) §4 and DESIGN §4.3; this section
fixes only the frames.

### 8.5 Upgrade v0 → v1

**Upgrade order: kian first, workers second.** There is **no v0 compatibility shim** — a peer on the
wrong revision is refused with `version_mismatch` plus one audit line, never a half-compatible
connection ([ADR-021](decisions/ADR-021-runtime-worker-membership.md)). Window consequences, all
honest and visible:

- A v0 **static endpoint** dialed by v1 kian answers `hello{v:0}` ⇒ typed terminal
  `VersionMismatch`, one audit line, the route stays offline (never a fake connect).
- A v0 **worker** (a `kiand` with no `--register-to`) never registers; it reads offline until
  upgraded.
- A v1 worker pointed at a v0 kian gets a refused dial and keeps its bounded backoff.

### 8.6 Upgrade v1 → v2 (filesystem commands)

**Upgrade order: kian first, workers second.** v2 is additive on the wire — the `command`/`result`
frames keep their v1 bytes exactly; the only new frames are `fs_command`/`fs_result`, and the
handshake revision moves 1 → 2. There is **no compatibility shim**: a v1 worker (which cannot decode
v2) is refused `version_mismatch` and stays offline until it is upgraded; a v2 worker pointed at a
v1 kian is refused and keeps its bounded backoff. Window consequences:

- A v1 worker reads offline (typed terminal refusal at the listener) while the v2 kian runs; the
  queue keeps parking its rows — no lost work, no cross-worker dispatch.
- A v2 kian's queue migration v3 adds the `kind` column with `DEFAULT 'exec'`: every pre-v3 row
  decodes as the exec family and re-drives byte-identically after the upgrade. Fs rows exist only
  after the upgrade.
- The worker's `--workspace-root` defaults to its working directory; an explicit root must exist
  and be a directory (fail-closed at startup).

### 8.7 Upgrade v2 → v3 (worker-declared capabilities)

**Upgrade order: kian first, workers second.** v3 is additive on the wire: every v2 frame keeps its
bytes; the only change is the optional `capabilities` key on `register`, and the handshake revision
moves 2 → 3. There is **no compatibility shim**: a v2 worker is refused `version_mismatch` and stays
offline until upgraded; a v3 worker pointed at a v2 kian is refused and keeps its bounded backoff.
Window consequences:

- A v2 worker reads offline (typed terminal refusal at the listener) while the v3 kian runs; its
  parked rows stay parked — no lost work, no cross-worker dispatch.
- The registry cache migration v5 adds a nullable `capabilities` TEXT column. Pre-v5 rows read as
  an empty list; a registration that omits the key clears the cached list (the latest declaration
  is the fact). `list_workers`/`kian workers` keep serving registry-only ids; their
  `declaration_stale` flag now also covers the cached capabilities.
- Static endpoints have no capability declaration in v3 (`hello` is unchanged); a static pin's
  catalog row omits the field. This is recorded as a non-goal, not an accident.

### 8.8 Upgrade v3 → v4 (worker-declared local agents)

**Upgrade order: kian first, workers second.** v4 is additive on the wire: every v3 frame keeps its
bytes; the additions are the optional `agents` key on `register` and the
`agent_command`/`agent_result` pair, and the handshake revision moves 3 → 4. There is **no
compatibility shim**: a v3 worker is refused `version_mismatch` and stays offline until upgraded; a
v4 worker pointed at a v3 kian is refused and keeps its bounded backoff. Window consequences:

- A v3 worker reads offline (typed terminal refusal at the listener) while the v4 kian runs; its
  parked rows stay parked — no lost work, no cross-worker dispatch.
- The registry cache migration v7 adds a nullable `agents` TEXT column. `exec_queue.kind` accepts
  the new `agent` value without a queue migration (TEXT, no CHECK constraint); `async_jobs`
  migration v8 adds a nullable `kind` TEXT column with `DEFAULT 'exec'`. Pre-v7 rows read as an
  empty declaration; pre-v8 async rows decode as the exec family.
- A registration that omits `agents` clears the cached list (the latest declaration is the fact).
  `list_workers`/`kian workers` keep serving registry-only ids, and `declaration_stale` now covers
  the cached agents as well.
- Static endpoints declare no agents in v4 (`hello` is unchanged); `agent_list` reports
  `source: "static_pin"` and every agent run is refused. This is recorded as a non-goal, not an
  accident.
- A downgrade to v3 is unsupported while `kind='agent'` queue rows exist: a v3 kian cannot decode
  them (the same property the v2 filesystem rows have).

### 8.9 Upgrade v4 → v5 (agent priority, progress, resume, usage)

**Upgrade order: kian first, workers second.** v5 is additive on the wire: every v4 frame keeps its
bytes, the two agent frames gain optional fields (`session_id`/`priority` on the command,
`session_id`/`partial`/`usage` on the result), there is one new worker frame
(`agent_progress`), and the handshake revision moves 4 → 5. There is **no compatibility shim**: a v4
worker is refused `version_mismatch` and stays offline until upgraded; a v5 worker pointed at a v4
kian is refused and keeps its bounded backoff. Window consequences:

- A v4 worker reads offline (typed terminal refusal at the listener) while the v5 kian runs; its
  parked rows stay parked — no lost work, no cross-worker dispatch.
- Queue migration **v9** adds `exec_queue.priority INTEGER NOT NULL DEFAULT 0`; pre-v9 rows read as
  priority 0 and claim order becomes `priority DESC, created_at ASC`.
- Async-job migration **v10** adds `async_jobs.progress TEXT`. Pre-v10 rows and jobs that reported
  no progress serve an empty `progress`; the job itself still settles exactly once.
- A `session_id` the installed CLI rejects is an honest non-zero run, never a silent fresh session;
  an adapter that cannot resume omits the field instead of failing startup.
- A downgrade to v4 is unsupported while v5 workers exist: v4 cannot decode the widened agent
  frames' new fields and would lose `agent_progress`. The stored rows remain decodable, but a
  downgraded server must not be used to drive a v5 worker.
- The T1 bounds — `MAX_FRAME_BYTES = 8 MiB` and the raised endpoint result-cache entry cap — are
  local hardening, not wire changes; they ship independently and do not change any frame.

### 8.10 Upgrade v5 → v6 (agent cancel)

**Upgrade order: kian first, workers second.** v6 is additive on the wire: every v5 frame keeps its
bytes; the additions are the `agent_cancel` server frame and the optional `cancelled` member on
`AgentResult`, and the handshake revision moves 5 → 6
([ADR-130](decisions/ADR-130-interrupting-a-worker-agent-run.md)). There is **no compatibility
shim**: a v5 worker is refused `version_mismatch` and stays offline until upgraded; a v6 worker
pointed at a v5 kian is refused and keeps its bounded backoff. Window consequences:

- A v5 worker reads offline (typed terminal refusal at the listener) while the v6 kian runs; its
  parked rows stay parked — no lost work, no cross-worker dispatch.
- No queue or async-job migration: a cancel changes no row's state machine, and a settled
  `cancelled` result fits the existing result column. A downgrade to v5 is safe for stored rows
  (the extra member is ignored by a v5 reader) but must not be used to drive a v6 worker.
- While a worker is mid-upgrade, a stop settles the row `cancelled` and no frame is delivered; the
  child then runs to its own kill bound, exactly the pre-v6 behavior the ADR replaces.
- Cancel is best-effort by contract: a lost frame, a dead route or a worker restart never changes a
  row's durable outcome — the lease/abandon rules still decide it.

### 8.11 Upgrade v6 → v7 (worker policy refusal)

**Upgrade order: kian first, workers second.** v7 is additive on the wire: every v6 frame keeps
its bytes; the only additions are the optional `refused` member on `AgentResult` and the
handshake revision 6 → 7 ([ADR-132](decisions/ADR-132-worker-run-policy-gate.md)). There is **no
compatibility shim**: a v6 worker is refused `version_mismatch` and stays offline until upgraded;
a v7 worker pointed at a v6 kian is refused and keeps its bounded backoff. Window consequences:

- A v6 worker reads offline (typed terminal refusal at the listener) while the v7 kian runs; its
  parked rows stay parked — no lost work, no cross-worker dispatch.
- No queue or async-job migration: a refusal changes no row's state machine, and it settles
  through the same result column as any other agent outcome. A downgrade to v6 is safe for stored
  rows (the extra member is ignored by a v6 reader) but must not be used to drive a v7 worker.
- A worker with no `agents.policy` behaves exactly as at v6: the gate is absent, not default-deny,
  so an upgrade never starts refusing runs that used to execute.
- A refusal is durable evidence, not a retry hint: it is cached like any other result, so the same
  command id is never re-run, and a caller that retries the same request on the same worker gets
  the same refusal until the worker's configuration changes.
## 9. Versioning and freeze

### 9.1 Frozen surface

- Endpoint paths and methods in §1.
- JSON-RPC method names, required param names, result field names, and the error-code registry.
- SSE frame names (`kian`, `status`, `done`, `error`) and their `data` shape.
- `/metrics` top-level keys and their meaning (nested fields additive).
- `/healthz` status (always `200`) and its `ok` field (every other key is additive).
- Webhook required headers and the status matrix.
- KiandProto frame `type` values and payload field names within a `PROTOCOL_VERSION`; the v7
  register (including `capabilities` and `agents`)/rejected/fs/agent/agent_progress/agent_cancel
  frames, the closed five-reason set and the closed four-code `refused` set, pinned by both halves'
  goldens.

### 9.2 Change classes

- **Additive** (allowed in v0): a new method or path, a new optional param, a new optional result
  field, a new documented error code, a new metrics nested field, a new webhook event type.
  Additive changes ship with this file and tests updated in the same change.
  The job-status route, `job_status` method, `status` frame, `done` use and `-32009` belong to this
  class ([ADR-088](decisions/ADR-088-job-status-serving-surface.md), accepted).
- **Breaking** (requires a new design decision): removing/renaming a method, param, result field, error
  code, SSE frame, metrics key or KiandProto frame; changing a status code's meaning; changing the
  trust model; changing a KiandProto handshake or the rejection reason set. The wire is frozen
  additive-only after the `kian-sdk` freeze — the SDK's public
  surface *is* this contract. The KiandProto v0 → v1 bump (register mode, worker-dial) is the
  recorded instance: [ADR-021](decisions/ADR-021-runtime-worker-membership.md), §8.5; the v1 → v2
  bump (worker filesystem commands) is [ADR-023](decisions/ADR-023-worker-fs-tools.md), §8.6; the
  v2 → v3 bump (worker-declared capabilities) is
  [ADR-032](decisions/ADR-032-worker-declared-capabilities.md), §8.7; the v3 → v4 bump (worker-
  declared local agents) is [ADR-125](decisions/ADR-125-worker-delegated-local-agents.md), §8.8;
  the v4 → v5 bump (agent priority, progress, resume and usage) is
  [ADR-128](decisions/ADR-128-worker-agent-bounds-progress-resume.md), §8.9; the v5 → v6 bump
  (agent cancel) is [ADR-130](decisions/ADR-130-interrupting-a-worker-agent-run.md), §8.10; the
  v6 → v7 bump (worker policy refusal) is
  [ADR-132](decisions/ADR-132-worker-run-policy-gate.md), §8.11.

### 9.3 Version numbers

This file is **v0** (the version marker in the title). `kian-sdk` is `0.1.1`; its golden fixtures
pin the current bytes. KiandProto carries its own `PROTOCOL_VERSION`. There is no JSON-RPC
`version` field and no URL versioning — additions are called out here.

## 10. Change protocol (required for every wire change)

### 10.1 Order of work

1. **Update this document first** — it is the gate; a wire change not described here is not
   approved.
2. If the change is semantic (new primitive, trust boundary, behavior), update
   `design/DESIGN.md` §5 (link, do not duplicate this table) and write an ADR when the decision is
   architectural.
3. Implement in `kian-cli` (handlers/router) and, for any client-visible method, in `kian-sdk`
   (typed surface + golden fixtures).
4. Update the method catalog here and the drift test in the same change.
5. Update `docs/SPEC.md` §2.4/§3 and the README only where they enumerate the surface.
6. Run the four gates plus `cargo test -p kian-cli --test docs_map`.

### 10.2 Required enforcement

| Contract | Enforcement |
|---|---|
| Method catalog ↔ dispatch arms | `docs_map.rs` catalog-drift test |
| Request/response bytes per client method | `kian-sdk/tests/golden_wire.rs` + `tests/fixtures/` |
| SSE frames and termination | `kian-sdk` SSE parser tests, `kian-cli/tests/e2e_serve.rs` |
| Fan-in frames, caps, filters, tail-only start | `kian-cli/tests/fan_in_e2e.rs`, `kian-sdk` SSE parser tests (`KianFanIn`) |
| Job-status route, RPC, SSE and error mapping | job-status HTTP/RPC/SSE contract fixtures; malformed, unknown, archived, malformed-marker and pending-row cases |
| Webhook verification order and status matrix | `kian-cli/tests/webhook_receiver.rs` |
| Liveness response (always 200, `ok` stable) | `kian-cli/tests/e2e_serve.rs` |
| Ops error mapping | `kian-cli/tests/ops_commands.rs` |
| Live worker board (bundle gate 404/code, row shape, live-vs-cache fields, `activity` matrix and read-failure `unknown`) | `kian-cli/src/server.rs` mapping unit tests, `kian-cli/src/superagent.rs` row test, `kian-cli/tests/worker_board.rs`; the populated board against the real bundle is an out-of-tree run (ADR-123) |
| Iron rule (no execution symbols in handler modules) | `kian-cli/tests/iron_rule.rs` |
| KiandProto frames | `kian-exec` and `kian-endpoint` golden tests (dual, same commit) |

### 10.3 New method checklist

- [ ] Add the row to §3.1 or §4.1 and describe its semantics (or link the owner).
- [ ] Decide the error mapping; add new codes to §2.2 rather than inventing ad-hoc ones.
- [ ] If it is a client-visible method: `kian-sdk` typed wrapper + golden fixture (request and
      response bytes).
- [ ] Add/extend a test that pins behavior; update the dispatch-drift expectations.
- [ ] If the method changes who may call it, update §2.4 and the ADR trail.
- [ ] No arbitrary new HTTP endpoints: a new surface is a design decision (webhook was one,
      ADR-011).

## 11. Non-goals and the OpenAPI posture

- **No hand-written OpenAPI document.** The wire is JSON-RPC + SSE over one server, not a REST
  resource tree; describing many methods on one POST body in OpenAPI needs `oneOf`/`anyOf` and drifts
  from the semantics. This Markdown file plus the golden fixtures is the contract.
- If a machine-readable spec is ever required, **derive it** (OpenAPI 3.1 or JSON Schema) from this
  file and the fixtures as a build artifact; never let the derived artifact become the source of
  truth. The webhook and `/metrics` surfaces are the natural first candidates because they are
  single-resource HTTP surfaces.
- Out of scope in v0: authentication/authorization, multi-tenancy, quotas, a general REST mapping, an
  OpenAI-compatible server surface, a `/health` endpoint, Prometheus text exposition, rate limiting
  outside the webhook, resumable job-status snapshots, job list/query endpoints and status watches.
- The `kian` CLI is an operator surface (read-only commands open the store directly), not part of
  this API contract.
