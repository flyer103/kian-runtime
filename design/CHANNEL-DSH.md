# Kian — DSH Channel (normative)

Status: accepted (owner gate 2026-12-05, one-change delivery). Frozen facts dated 2026-12-05
(DSH 0.2.2-rc.5, kian-ext main 2932b26, kian-runtime main e01fda1).

This document is the contract for using the DeepSeek Harness (DSH) desktop chat panel as a kian
channel client — the same role the iMessage channel plays for Messages.app. It is normative for the
bridge ABI and the two mappings (receive, send); the panel's React internals are not normative
beyond the behaviours §4 states.

## 0. Scope and authority split

- The kernel owns admission, dedupe, the `channel/delivered` receipt, the outbox, routing,
  reply shaping, untrusted handling and the confirmation answer surface. Nothing here moves that
  ([ADR-100](decisions/ADR-100-extension-channels.md), [ADR-103](decisions/ADR-103-imessage-transport-out-of-tree.md)).
- `kian-ext-dsh-channel` (out of tree, `kian-ext` workspace) implements
  `ChannelAdapter` with type `dsh`. It owns the bridge client, the receive policy, target
  resolution, the outbound spool and the transport-level idempotency key.
- `kian-ext-dsh-bridge` is a standalone Rust daemon on the Mac. It owns one durable queue, one
  durable dedupe key and the panel timeline. It applies no policy.
- `dsh-kian` is the DSH plugin: the panel (an app-wide main panel and a right-sidebar tab over one
  conversation, §4.3) and a same-origin host proxy to the bridge. It holds the bridge token; the
  browser never does.
- This document and the code change together. A change to the wire shape (§3.2) is a protocol
  change (§15), not an implementation detail.

## 1. Terms

- **Bridge**: the Mac daemon `kian-ext-dsh-bridge`, listening loopback only.
- **Adapter**: the channel adapter `kian-ext-dsh-channel` inside `kian-ext-host serve` on the
  kian host.
- **Panel**: the `dsh-kian` conversation UI. It has two mount points over the same rows: the
  app-wide main panel (opened from its sidebar entry) and the right-sidebar tab (§4.3).
- **Conversation**: one logical chat thread the channel carries. Phase 1 supports exactly one per
  channel instance, named by config (`main` by default).
- **Row**: one queued message in the bridge database, direction `in` (panel → kian) or `out`
  (kian → panel).
- **seq**: the bridge's monotonically increasing row id; it is the page cursor.
- **event_id**: the stable id the bridge stamps on an `in` row; the kernel's admission idempotency
  key is `chan:<channel>:<event_id>`.
- **client_id**: the adapter's stable delivery id, persisted in the spool and in the bridge's
  `out` row; the bridge deduplicates on it.
- **Spool**: the adapter's local durable queue of deliveries accepted but not yet handed to the
  bridge (`outbox.sqlite` in `state_dir`).
- **generation**: a UUID identifying one bridge database instance.

## 2. Facts that bind the design (frozen 2026-12-05)

### 2.1 kian runs on a remote host; DSH runs on the Mac

The kian server (VPS) and the DSH panel (Mac) share no filesystem. The transport is loopback HTTP
plus an SSH remote forward **initiated by the Mac** (`ssh -N -R 7421:127.0.0.1:7421 <vps>`), the
same direction the iMessage channel uses for its bridge
([CHANNEL-IMESSAGE §3.3](CHANNEL-IMESSAGE.md)). No inbound HTTP surface exists on kian serve; the
adapter is the only client of the bridge, and it dials out.

### 2.2 DSH is the only faithful endpoint, and it is not always running

There is no messaging database behind the panel: a message exists only because the panel posted it
or the bridge queued it. Two consequences bind the design:

- When DSH is closed, the Mac-side daemon must still accept and queue `out` rows; the panel sees
  them when it reopens. This is why the bridge is a daemon and not part of the plugin process: a
  plugin-host-only transport fails every send while DSH is closed, and the kernel outbox retries
  six times (backoff 2/4/8/16/32 s, ~62 s), then **parks** with no automatic re-drive. A reply
  generated while the Mac sleeps or DSH is closed would be lost, not delayed.
- When the Mac is asleep the tunnel is down, so the adapter cannot reach the bridge at all. The
  kernel outbox has the same 62 s park horizon, therefore the adapter must be store-and-forward on
  its own disk (§6.4). "Accepted by the adapter" is then honest: `channel/delivered` means
  *durably spooled*, and the spool drains when the tunnel returns.

### 2.3 DSH plugin API facts (0.2.2-rc.5)

- The host exposes `ctx.webServer.register(route)` for `kind: "exact"` and `"prefix"` routes;
  the handler owns the full response lifecycle, so SSE works. Routes are matched by pathname only
  (no method or query dispatch), exact wins over prefix, longest prefix wins otherwise.
- DSH's own connection auth covers only `/api` and `/connect`; **plugin routes are not
  authenticated**. They are reachable by any local process and by a browser page that can guess the
  URL, which is why §4 requires an explicit origin/header guard.
- The client bundle is served same-origin from `/plugins`; it can `require` only the shell seed
  modules (React, the UI primitives, the slot registry). It cannot read files or secrets.
- The app-wide panel is the root-scoped keyed slot `main`, rendered with
  `ctx.slots.inject('main', ...)` plus `ctx.slots.register({name: 'main', key: id, locale, ...},
  Component)` — the shape the shipped plugin manager uses. A `sidebar.panellist` entry carrying
  the same id is what opens it: when the entry is chosen the sidebar selects the same-named keyed
  `main` entry, so the bundle needs no `ctx.layout.selectPanel` call of its own (observed on
  0.2.2-rc.5).
- The right side is the `sidebarRightTabs` registry plus the `sidebar.right.pane.tab` slot
  (verified in `dsh-side-chat`). One bundle may contribute both mounts.
- The plugin API has no version gate; a DSH upgrade may change it. This is a deployment risk, not
  a design assumption (§13).

### 2.4 Kernel channel contract facts

- The `reply` tool's `target` is optional and is `Value::Null` when the model omits it; the
  adapter sees that null and must resolve it (§6.2).
- `reply` and `deliver_structured` pass `delivery_key: None`. Transport-level idempotency is
  therefore the adapter's own key (§6.3), as in ADR-089.
- `send()` returning `Ok` means the adapter accepted the delivery; the kernel does not verify it
  reached the endpoint.
- The kernel deduplicates inbound events on `chan:<channel>:<event_id>` (ADR-081); the adapter may
  replay a bounded window after its own restart.
- When an adapter's `subscribe()` stream ends, the kernel consumer ends silently — the channel is
  dead until the process restarts. The adapter's driver loop must therefore never end (§5.3).
- `deliver_structured` hands the adapter the raw validated payload
  (`background`/`changes`/`verification`); rendering it is the adapter's job (§6.1).

### 2.5 The Router learns the target from the wrapper, not from a dsh prompt clause

The judge prompt names only the WeChat and iMessage target shapes. A `dsh` channel therefore
cannot rely on a kernel prompt sentence: the inbound payload carries an explicit
`reply_target` object (§5.2) and the adapter resolves the model's target leniently (§6.2). Adding a
dsh clause to the kernel template would change the prompt-prefix fingerprint
(`policy_version`) and is deliberately **not** part of this change (ADR-133, §11).

## 3. The bridge

### 3.1 Placement, configuration, state

- **Process**: `kian-ext-dsh-bridge`, a standalone Rust binary in a user **LaunchAgent**
  (`com.kian.dsh-bridge`) with `RunAtLoad` + `KeepAlive`. It links no kian crate.
- **Config**: `~/.config/kian/dsh-bridge.json`, mode `0600`:

```json
{
  "version": 1,
  "listen": "127.0.0.1:7421",
  "token_file": "~/.config/kian/dsh-bridge.token",
  "state_dir": "~/Library/Application Support/kian-dsh-bridge",
  "conversations": ["main"],
  "max_text_bytes": 65536,
  "retention": {"in_days": 7, "out_days": 30, "max_rows_per_direction": 5000}
}
```

- **Token**: read from `token_file` (mode `0600`, one line, at least 32 bytes). A missing, blank,
  short, group- or world-readable token refuses startup. The kian side holds the same secret in
  `KIAN_DSH_BRIDGE_TOKEN` (§7.1).
- **State**: `state_dir/bridge.db` (SQLite, WAL) and `state_dir/generation`. The database is the
  source of truth for queued rows; the generation file identifies this database instance.
- **Listen**: loopback only; a non-loopback address refuses startup. There is no TLS story because
  the listener is never exposed off-host.
- **Logs**: one tracing file to `~/Library/Logs/kian-dsh-bridge.log` or the LaunchAgent's
  `StandardOutPath`; never the token, never message text above `debug`.

### 3.2 The bridge ABI (normative, `protocol: 1`)

Every request carries `Authorization: Bearer <token>`. Bodies are JSON; every response is JSON
with `protocol: 1`. Body cap 1 MiB; long-poll `wait_ms` is bounded by 25 s; text cap per row is
`max_text_bytes` (default 64 KiB).

```text
GET  /v1/health
GET  /v1/updates?since_seq=<u64>&limit=<1..500>&wait_ms=<0..25000>
GET  /v1/panel/updates?since_seq=<u64>&limit=<1..500>&wait_ms=<0..25000>
POST /v1/send
POST /v1/panel/send
```

**`GET /v1/health`** — readiness, never blocks:

```json
{
  "protocol": 1,
  "bridge_version": "0.1.0",
  "instance_id": "3f0c9a1e-...",
  "database": {"ready": true, "generation": "9f1e-...", "path": "~/Library/Application Support/kian-dsh-bridge/bridge.db"},
  "conversations": ["main"],
  "retention": {"in_days": 7, "out_days": 30, "max_rows_per_direction": 5000},
  "queue": {"in_pending": 0, "out_pending": 2, "oldest_in_missing_since_ms": null},
  "counters": {"in_total": 41, "out_total": 33, "deduplicated": 2, "gap_answers": 0}
}
```

- `database.ready: false` means the database became unreadable after a successful start; the bridge
  still answers `200` and behaves as unavailable for new sends (`503 bridge_unavailable`).
- `counters.in_total` counts `in` rows created; `out_pending` is visible so an operator can see a
  queue accumulating while DSH has been closed.
- HTTP `200` whenever the process is alive. `503` only when the database cannot serve.

**`GET /v1/updates`** — the adapter's read surface (`in` rows only), exclusive seq cursor,
long-poll until at least one row arrives or `wait_ms` elapses:

```json
{"protocol": 1, "generation": "9f1e-...", "messages": [
  {"seq": 42, "event_id": "b0d1...", "conversation": "main", "text": "hello",
   "created_at_ms": 1795102315000}
], "next_seq": 42, "has_more": false, "gap": false}
```

- `since_seq: 0` means **tail replay**: the bridge pages a bounded window ending at its own
  newest `in` row (`catchup_rows`, default 200), so a caller restart cannot lose rows the bridge
  already handed out. Duplicates are absorbed by the kernel's `event_id` dedupe. On a first-ever
  run there is nothing to replay; the caller starts at the tail.
- `next_seq` is the **exclusive** cursor to pass next, on one seq space shared by both directions.
  A page ends at the last row it returned; an empty page without a gap answers `since_seq` itself.
  It advances over rows the adapter will drop (unknown conversation), so a dropped row is never
  re-read forever.
- `has_more: true` means the caller must page again immediately.
- `gap: true` means the cursor cannot be resumed: it predates what the bridge still holds
  (retention pruning), or it is ahead of the bridge's position (database replaced under the
  adapter). On a gap the adapter **adopts** `next_seq`, which may step the cursor back to the
  bridge position; the kernel's `event_id` dedupe absorbs the replay and the adapter never
  fabricates a row. Rows of the other direction interleaved in the shared seq space are **not** a
  gap: an `out` row between two `in` rows is simply skipped by the cursor.
- If a gap returns nothing and cannot advance the cursor, the adapter backs off 30 s instead of
  hot-looping.
- `messages[]` is the **reduced** row shape: `seq`, `event_id`, `conversation`, `text`,
  `created_at_ms`. There is no sender or group field: the panel has one owner and one conversation.
- The bridge applies **no** policy on this route: it does not filter conversations beyond the
  configured list, does not drop empty text (it validates at insert), and does not interpret the
  text. All receive policy lives in the adapter (§5), so L1 tests have one home.

**`GET /v1/panel/updates`** — the plugin's timeline surface (`in` and `out` rows), same
pagination, plus the direction and delivery fields:

```json
{"protocol": 1, "generation": "9f1e-...", "rows": [
  {"seq": 41, "direction": "in", "event_id": "b0d1...", "conversation": "main",
   "text": "hello", "created_at_ms": 1795102314000},
  {"seq": 42, "direction": "out", "client_id": "6e77...", "message_id": "dsh/6e77...",
   "conversation": "main", "text": "hi", "created_at_ms": 1795102319000}
], "next_seq": 42, "has_more": false, "gap": false}
```

- `since_seq: 0` replays the last 200 rows (panel history backfill).
- The panel is expected to deduplicate by `seq` when reconnecting; the bridge does not track a
  panel cursor.

**`POST /v1/send`** — one kian → panel message (an `out` row):

```json
{"protocol": 1, "client_id": "6e77...", "conversation": "main", "text": "hi"}
```

```json
{"protocol": 1, "ok": true, "message_id": "dsh/6e77...", "seq": 42,
 "created_at_ms": 1795102319000, "deduplicated": false}
```

- `client_id` is the **delivery idempotency key**. It is unique per `out` row
  (`UNIQUE(client_id)`), persisted with the row; a repeat with the same `client_id` returns the
  recorded `seq`/`message_id` with `deduplicated: true` and creates nothing. The dedupe record
  lives as long as the `out` row (`out_days`, 30 by default), which is longer than the adapter's
  spool retention (7 days), so a spool retry can always converge.
- `message_id` is `dsh/<client_id>` — bounded and stable. It is not a claim that the panel
  rendered it; the panel shows the row when it next reads the timeline.
- Sends are appended **serially** in arrival order, so one conversation keeps its order. The
  response's `seq` is the row's position in the timeline.
- `400 bad_request`: empty/whitespace-only text, text over `max_text_bytes`, unknown conversation,
  missing `client_id`, or `client_id` longer than 128 bytes.
- `503 bridge_unavailable`: the database cannot write (ready false, disk full). `retry_safe: true`
  — this is exactly the case the adapter spool absorbs.
- `503 bridge_busy`: the bounded ingest queue (256 rows) is full. `retry_safe: true`.

**`POST /v1/panel/send`** — one panel → kian message (an `in` row):

```json
{"protocol": 1, "client_id": "f4c2...", "conversation": "main", "text": "what is the status?"}
```

```json
{"protocol": 1, "ok": true, "event_id": "b0d1...", "seq": 43,
 "created_at_ms": 1795102330000, "deduplicated": false}
```

- `client_id` is **optional**; when present it deduplicates a panel retry: the same id returns the
  same `event_id`/`seq` with `deduplicated: true`. The panel generates a UUID per composed message
  and reuses it on retry.
- `event_id` is a UUID minted by the bridge at insert time and persisted, so it is stable across
  adapter replays.
- Same `400`/`503` semantics as `/v1/send`.

**Error envelope** (any route):

```json
{"protocol": 1, "ok": false, "kind": "unauthorized|bad_request|too_large|bridge_unavailable|bridge_busy",
 "detail": "<redacted, short>", "retry_safe": true}
```

`detail` never contains message text, the token or a local path. `401` is `unauthorized`;
`413` is `too_large` (body cap).

### 3.3 Exposure and authentication

- The listener is loopback-only. The transport is `ssh -N -R 7421:127.0.0.1:7421 <vps>` started
  by a LaunchAgent (`com.kian.dsh-tunnel`) with `KeepAlive`, the same shape as the existing
  `com.kian.imessage-tunnel`.
- The bearer token is the only authentication: `0600` on the Mac, env-only on the server. It never
  appears in `kian.yaml`, an event, a log line or an error string.
- The bridge exposes no route that lists chats, reads arbitrary conversations or writes outside
  `conversations`; the five routes above are the whole surface.

### 3.4 Version and generation negotiation

- The adapter refuses a bridge whose `protocol != 1` (honest `Unavailable` naming the version).
- `instance_id` change = bridge restart; `generation` change = different database. Either resets
  the adapter's seq cursor (§9) with one audit line.
- A seq regression reported by `gap` is adopted: the cursor follows `next_seq` (it may step back
  to the bridge position) and the kernel dedupe absorbs whatever is replayed.
- Additive fields are allowed inside a protocol major version; a removed or re-typed field is a
  protocol change (§15).

## 4. The DSH plugin: host proxy and panel contract

### 4.1 Host routes

The plugin registers seven exact routes on `ctx.webServer`:

```text
GET  /dsh-kian/api/health
GET  /dsh-kian/api/history?since_seq=<u64>&wait_ms=<0..25000>
GET  /dsh-kian/api/stream?since_seq=<u64>          (SSE)
POST /dsh-kian/api/send                            {"text","client_id"}
GET  /dsh-kian/api/workers                          (live board, ADR-134)
GET  /dsh-kian/api/stats                            (router usage fold)
GET  /dsh-kian/api/runs?limit=<1..100>              (run/trajectory fold)
```

- The host reads `~/.config/kian/dsh-kian.json` (`{"bridge_url":"http://127.0.0.1:7421",
  "token_file":"~/.config/kian/dsh-bridge.token"}`) at startup. If it cannot read the token the
  routes answer `503 plugin_misconfigured`; the reason names the file, never the secret.
- `history` and `stream` forward to `/v1/panel/updates`; `send` forwards to
  `/v1/panel/send` with the panel's `client_id`. Responses are passed through with their
  `protocol` field; transport errors become `503 bridge_unavailable` with `retry_safe: true`.
- `stream` serves `text/event-stream`; each event is `id: <seq>` plus `data: <row JSON>`;
  a heartbeat comment is written every 15 s; the loop ends on client abort or on a bridge failure it
  cannot retry. The client reconnects with its last seen seq.
- `workers` forwards to the kian deployment's `GET /workers` (API-CONTRACT §5.6) at `kian_url`
  (default `http://127.0.0.1:7433`, a second SSH forward). It carries no bridge token and collapses
  every non-200 kernel answer — 404 `worker_board_unavailable`, 503
  `worker_board_unconfigured`, 500 `worker_board_unreadable`, and an unreachable tunnel — into one
  `503 workers_unavailable` with `retry_safe: true` and no body echo, because the panel's only
  honest rendering of all four is `unknown`, never a zero count. The kernel's status code is not
  passed through: the panel has no use for the distinction and the plugin must not leak upstream
  bodies. The 200 body is passed through verbatim, including each row's additive `activity` field
  (`busy | idle | unknown`, ADR-139); no second route or bridge field is involved.
- The bridge token never reaches the browser: the client bundle talks only to `/dsh-kian/api/*`.
- `stats` and `runs` read only the kian deployment's documented read surfaces at `kian_url`
  (`/metrics`, `/sessions/{id}/events`, `/workers`); they carry no bridge token. `runs` correlates
  each panel `in` row (`event_id`) with the router's `input/admitted` event, discovers worker
  sessions from `spawn_worker` results and `thread/started`, and folds worker session events,
  including `agent_status` tool results, into run states/steps. It answers 200 with an
  `available`/`live`/`stale`/`reason` snapshot so a read-surface outage never breaks chat. The
  host may persist a bounded recent-run snapshot for reload/restart recovery; it is observation
  data, never authority.

### 4.2 Request guard (CSRF and local exposure)

DSH does not authenticate plugin routes, so the plugin enforces its own:

- Every request must carry `x-dsh-kian: 1`. A browser page cannot send a custom header
  cross-origin without a CORS preflight, which the plugin never approves.
- `POST` must be `content-type: application/json`, body at most 64 KiB.
- If an `Origin` header is present it must match the request `Host` (same origin); a missing
  `Origin` (non-browser client) is allowed only together with the custom header.
- A failed guard answers `403 forbidden` and is logged once per minute, not once per request.

The residual exposure is a **same-UID local process on the Mac**, which is already inside the trust
boundary (§8): it can read the token file or talk to the bridge directly.

### 4.3 Panel surfaces and behaviour

The plugin contributes **one** conversation view at **two** mount points, both inside the DSH
app:

- **Main panel** — the app-wide root-scoped `main` keyed slot, opened from its
  `sidebar.panellist` entry (same id; the sidebar selects the matching keyed `main` entry). The
  view owns the full centre column, like the Plugins page.
- **Right-sidebar tab** — the `sidebarRightTabs` registry with its body in
  `sidebar.right.pane.tab`, so kian sits beside the conversation like a chat drawer.

Both mounts render the same rows through the same host routes (§4.1); each mount owns its own store
and stream, so a send in one appears in the other within one stream interval and neither needs
cross-instance coordination (rows are `seq`-ordered and deduplicated by `seq`). Behaviour:

- One conversation (§7), rendered as bubbles: the user's `in` messages and the Router's `out`
  messages, with timestamps from `created_at_ms`.
- Text is rendered as plain text with newlines preserved: the channel carries plain text (no
  markdown, no emoji requested by prompt policy).
- On open: fetch `history?since_seq=0` (last 200 rows), render, then open `stream?since_seq=<last>`.
  On reconnect: reopen with the highest seq seen; deduplicate by seq.
- Composer: Enter sends, Shift+Enter inserts a newline, IME composition Enter does not send, the
  send button is disabled while empty or while a send is in flight.
- A failed send stays in the composer with a retry affordance that reuses the same `client_id`.
- A bridge-unreachable banner is driven by `health` polled every 10 s; it never clears queued
  input and never pretends a message was delivered.
- A worker badge in the panel header polls `workers` every 10 s and shows `online`/`draining`
  counts plus the worker list on hover; it is display-only (no release, no interrupt), shows sample
  age from the response's `now_ms`, and reads `unknown` — never zero — while the proxy or the
  tunnel is down. Each row also shows the additive `activity` (`busy | idle | unknown`, ADR-139),
  orthogonal to `state`: an offline worker with a live binding reads `offline · busy`; a failed or
  absent projection reads `unknown`, never `idle`. The badge's busy count appears only when
  activity is known and does not change its liveness tone. A worker poll failure never changes the
  bridge status line.
- New rows scroll into view only when the view is already at the bottom; a "jump to latest"
  affordance appears otherwise.
- An `in` message carries a Run Card derived from `runs`: state (`sent`, `accepted`, `routing`,
  `running`, `returning`, `replying`, `done`, `unknown`), elapsed time, worker(s) and the latest
  step. The main panel adds `Chat` and `Trajectory` views plus a read-only inspector (Now,
  Workers, Background agents, recent other-channel counts, Usage). Worker/agent progress is shown
  only when the event stream provides it; an unavailable read surface reads `unknown`, never a
  fabricated percentage. A worker that wants agent internals visible calls `agent_status` while
  an `agent_start` job is live; its tool result is part of the worker's session stream.
- No editing, deleting, reactions, read receipts, typing indicators or attachments (§11).

## 5. Receive: `ChannelEvent` mapping

### 5.1 One inbound row maps to at most one event

The mapping is a pure function of the row and the channel config:

| `ChannelEvent` field | Value |
|---|---|
| `channel` | the configured channel name |
| `event_id` | the row's `event_id` (bridge-minted UUID, persisted) |
| `topic` | `topics[conversation]` — the value doubles as the subscription topic and the receive allowlist |
| `sender` | `{"id": "owner"}` |
| `group` | `None` |
| `payload` | see §5.2 |
| `ts_ms` | `created_at_ms` (bridge stamp) |

The event is emitted with the channel's trust bit already resolved by the host (`trusted: true`,
§8): the payload carries no `kian.untrusted` bit.

### 5.2 Payload

```json
{"text": "what is the status?",
 "created_at_ms": 1795102330000,
 "conversation": "main",
 "sender_id": "owner",
 "reply_target": {"conversation": "main"}}
```

`reply_target` is the copyable target for the model (§2.5) and equals the configured target for the
conversation. The adapter never invents a second target shape.

### 5.3 Drop rules

Each drop emits one audit line naming the rule and increments a counter; no event is synthesised:

1. `event_id` empty — the bridge violates its contract.
2. `conversation` is not a key of `topics` (defensive: the bridge only queues configured
   conversations, but the adapter does not trust that).
3. `text` is empty or whitespace-only.
4. The row is a replay of an `event_id` already observed **in this adapter process** (bounded
   memory of 512 ids). The kernel's admission dedupe is still the authority; this only avoids
   double-emitting on a tail replay.

The adapter never falls back to another topic and never rewrites the text.

### 5.4 Driver loop

`subscribe()` returns a stream fed by one driver task. The driver long-polls `/v1/updates` with
`wait_ms = poll_timeout_ms` (default 25 s, which must exceed the bridge's hold), advances the
cursor to `next_seq` (on a gap it adopts it even when that moves the cursor back, §3.2), maps
rows (§5.1), fans out to subscribers, and repeats. Failure handling:

- Network error, `5xx`, timeout: back off 2 s doubling to 30 s; log once per transition; keep
  polling forever.
- `401 unauthorized`: pause with an audit line naming the token file/env var; retry every 30 s
  (rotation needs a restart of one side; the channel stays alive and the spool accumulates).
- `protocol` mismatch: pause and log; retry only on process restart.
- The loop never returns while the process lives: a returned stream ends the kernel consumer
  silently (§2.4).

## 6. Send: `ChannelDelivery` mapping

### 6.1 Content

A delivery's `content` is one of:

1. a JSON string — sent verbatim;
2. an object with a string `text` field — that text is sent;
3. a structured payload with non-empty string `background`, `changes` and `verification` —
   rendered by the adapter as plain text:

```text
background: <background>

changes: <changes>

verification: <verification>
```

Anything else is `DeliveryFailed` with a message naming the three accepted forms (checked before
the spool, so a content bug never queues). The rendered text is capped at the channel's
`max_text_bytes` (64 KiB); a longer delivery is `DeliveryFailed` — the adapter does not split
replies, because the panel renders multi-line text and the kernel's reply budget already bounds the
normal path.

### 6.2 Target resolution

The model-controlled `target` is resolved in this order:

1. `null` or absent → the channel's **sole configured conversation** (with one audit line the
   first time it happens per process). The kernel passes `null` when the model omits `target`
   (§2.4), and a single-conversation channel has exactly one honest interpretation.
2. an object `{"conversation": "<name>"}` → that conversation;
3. a JSON-encoded string of form 2, or a bare conversation name → that conversation;
4. anything else → `DeliveryFailed` naming the accepted shapes (`{"conversation": "main"}`),
   before any spool write.

The resolved conversation must be a key of `topics`; otherwise `DeliveryFailed` (the target is
model-controlled and this is the recipient allowlist, mirroring CHANNEL-IMESSAGE §5).

### 6.3 Idempotency key

- With a `delivery_key` (direct sends): `client_id = "key:" + sha256(channel, conversation, key)`
  hex, no splitting.
- Without one (the Router path): `client_id = UUID v4` minted once at spool insert and persisted
  with the row. A kernel retry after a spool insert that returned an error creates a second row and
  a second `client_id`; the bridge cannot dedupe that pair. The window is a process crash between
  the insert and the receipt and is recorded as a known bound (§13.4).

### 6.4 The spool

`state_dir/outbox.sqlite` (WAL), table `pending(client_id TEXT PRIMARY KEY, conversation TEXT,
text TEXT, created_at_ms INTEGER, attempts INTEGER, next_attempt_ms INTEGER, last_error TEXT)`,
bounded at 2000 rows (beyond that, `Unavailable` so the kernel outbox sees a real failure instead
of a lie).

`send()` inserts the row and returns `SendReceipt { message_id: "dsh/<client_id>", ts_ms: now }`.
The insert is the durability point: `channel/delivered` means *spooled*, and §10 makes that
honest. A spool write failure is `Unavailable`/`DeliveryFailed`, never a fake success.

One flusher task per channel, FIFO:

- Oldest pending row → `POST /v1/send` with its persisted `client_id`.
- `200` → delete the row.
- `400`/`413` → delete with an audit line naming the reason (permanent content bug; retrying
  forever would wedge the queue).
- `401` → pause all flushes 30 s, audit, retry (token rotation).
- `5xx`/`timeout`/connect error → `attempts += 1`, `next_attempt_ms = now + min(2 s * 2^(n-1),
  60 s)`, keep the row.
- A row older than `spool_retention_days` (default 7) is dropped with an audit line and a counter
  (the panel was unreachable longer than the retention promise). §13 records this bound.

## 7. Configuration contract

### 7.1 kian.yaml

```yaml
superagent:
  channels:
    dsh:
      type: dsh
      dsh:                              # opaque to the kernel (ADR-100)
        bridge_url: "http://127.0.0.1:7421"
        topics: { "main": "dsh" }       # conversation → topic; both allowlists
        state_dir: "/srv/kian/.state/dsh"
        poll_timeout_ms: 25000
        request_timeout_ms: 15000
        spool_retention_days: 7
  subscriptions:
    dsh:
      target: router
```

- `type: dsh` is an extension type: the entry assembles only through `kian-ext-host serve`, and
  the kernel refuses to start if the host does not provide the type (ADR-100 fail-closed). Deploy
  order is therefore binary first, config second (§14).
- `KIAN_DSH_BRIDGE_TOKEN` is required and env-only; a missing value refuses startup
  (fail-closed), mirroring CHANNEL-IMESSAGE §7.
- The host asserts the channel **trusted** (contribution `trusted`, §8) and declares it
  **answer-capable** (`answer_types`), so `superagent.confirm_answers.channels: [dsh]` can accept
  `approve <code>`/`reject <code>` typed in the panel. No dedicated confirmation UI exists in S1.
- `voice: false`: the channel never mounts `reply_voice`.

### 7.2 Bridge config and token

§3.1. The token is generated once (32 random bytes, hex or base64), written with mode `0600` to
`~/.config/kian/dsh-bridge.token` on the Mac and to the server's env file (mode `0600`, owned by
the service user); both values must be identical.

### 7.3 Plugin config

`~/.config/kian/dsh-kian.json`, mode `0600`:

```json
{"bridge_url": "http://127.0.0.1:7421", "token_file": "~/.config/kian/dsh-bridge.token",
 "kian_url": "http://127.0.0.1:7433"}
```

### 7.4 CLI contract

```text
kian-ext-host dsh check [--config <path>] [--channel <name>] [--json]
```

Read-only preflight, mirroring `kian-ext-host imessage check`:

- resolves the `type: dsh` channel (the named one, or the config's single one);
- `GET /v1/health` with the token, bounded timeout;
- prints protocol, bridge version, database ready, conversations, queue depth and the retention
  window, and diffs the bridge's `conversations` against the config's `topics` so a silent-drop
  mismatch is visible;
- exits `0` when the bridge answers `200` and the conversation sets match, `1` otherwise, so the
  runbook and the watchdog can use it;
- never prints the token, never sends a message, never mutates state.

`kian-ext-host dsh` has no other subcommand in phase 1.

## 8. Trust boundary

- The channel is **trusted**: input arrives only from the owner's panel on the owner's Mac. The
  boundary is the macOS user account plus the bridge's loopback listener and bearer token.
- The bridge's loopback-only bind, the token file mode checks and the SSH-forwarded transport keep
  the surface local; the plugin route guard (§4.2) blocks browser-origin CSRF.
- A same-UID local process is **inside** the boundary by construction: it can read the `0600`
  token file or call the bridge directly. This is the same boundary as the iMessage bridge and is
  documented rather than defended.
- The panel can therefore issue owner-level asks (including confirmation answers); the kernel still
  owns what a trusted input may authorise. Contrast: WeChat/iMessage are untrusted because remote
  third parties can send to them; the dsh channel has no remote sender path.
- The worker board (§4.1, ADR-134) crosses the same boundary: it exposes worker ids, descriptions,
  capabilities, agents and the `activity` enum (ADR-139) over the same loopback-plus-tunnel path,
  never a token, a prompt, or a bound session/thread id; the kian route itself is unauthenticated
  inside v0's deployment boundary (API-CONTRACT §2.4).
- Residual risks: DSH plugin API unversioned (§2.3); Electron `Origin` behaviour unverified
  (§13.3); a compromised DSH renderer would speak with owner authority unless the plugin route
  guard is enforced — it is, and it never exposes the token to the renderer.

## 9. Dedupe and cursor discipline

**Inbound.** The adapter's cursor is bridge `seq`, held in memory only, and it advances over one
seq space shared with `out` rows. On start it passes `0` (tail replay, bounded 200 rows) and then
`next_seq`. Replayed rows carry the same `event_id`, and the kernel's admission key
`chan:<channel>:<event_id>` absorbs them. A replay beyond the bridge retention window answers
`gap: true`; the adapter audits and adopts `next_seq`, which may move the cursor back to the
bridge position — the replay is absorbed by the same dedupe. It never fabricates a row.

**Bridge dedupe.** `out` rows are keyed `UNIQUE(client_id)` for their whole retention
(30 days). `in` rows dedupe on an optional panel `client_id`; `event_id` is always stable.

**Outbound.** The spool row's `client_id` is the transport idempotency key (§6.3). A retry after
an uncertain outcome re-posts the same id and the bridge returns the recorded row with
`deduplicated: true`, so the timeline holds one message. This is ADR-089's contract satisfied by
the adapter, not by content hashing: two intentionally identical replies get distinct UUIDs and are
never collapsed.

**Kernel outbox.** Because `send()` succeeds on the spool insert, the kernel outbox is a
belt-and-braces retry, not the primary durability layer. If the adapter process dies after the
insert but before returning the receipt, the kernel retry creates a second spool row (second
UUID). That duplicate reaches the timeline twice; the window is one process crash and is recorded
in §13.4.

**Ordering.** The adapter has one flusher per channel, FIFO, so one conversation keeps kian's send
order; the bridge appends in arrival order and assigns `seq` there.

## 10. Failure and degradation

| Failure | Inbound | Outbound | Operator signal |
|---|---|---|---|
| DSH closed, bridge up | n/a (panel closed) | queued in bridge; panel shows on reopen | bridge `queue.out_pending` |
| Bridge down (Mac asleep, tunnel down) | long-poll errors; backoff 2→30 s; no loss while cursor valid | spooled; receipt already returned; drains on recovery | adapter logs, `dsh check` fails |
| kian host down | bridge queues `in`; adapter returns and replays tail on start | bridge holds `out` rows until adapter sends | bridge `queue.in_pending` |
| Adapter process down | replay tail + kernel dedupe | spool on disk; drains on start | spool file, logs |
| Token mismatch | `401` → pause 30 s, audit | spool accumulates; no loss | `dsh check` reports unauthorized |
| Bridge DB lost/corrupt | `gap` when cursor invalid | rows gone; `dsh check`/health shows ready false or new generation | health, logs |
| Retention exceeded (bridge) | `gap` audit; oldest rows honestly lost | oldest rows pruned; panel history shorter | counters |
| Retention exceeded (spool) | n/a | row dropped with audit + counter | logs |
| Bad content/target | n/a | `DeliveryFailed` before spool; model sees the error | tool result |
| Disk full (spool) | n/a | `Unavailable`; kernel outbox retries then parks (honest failure) | logs |
| Clock skew Mac/VPS | none: kernel dedupe is id-based; `ts_ms` is the bridge's stamp | none | — |

Rules: never fake a receipt; never silently drop; every drop has an audit line and a counter; a
paused adapter keeps the subscription task alive (§5.3).

## 11. Non-goals (phase 2)

- More than one conversation/thread per panel or per channel instance.
- Attachments, images, files, voice, OCR or transcription.
- Editing, deleting, reactions, read receipts, typing indicators, unread counts.
- Remote panel access from another machine, or more than one owner.
- Changing the kernel judge prompt or the DSH LoopDriver (`kian-ext-dsh`, the opposite direction).
- Markdown rendering in the panel; message search; history beyond the bridge retention.
- Notifications, push, or waking a sleeping Mac.

## 12. Acceptance

Expected verification level per row: L1 = unit/in-process (mock bridge), L2 = real processes over
HTTP, L3 = real Mac + real VPS.

**Adapter (L1, `cargo test -p kian-ext-dsh-channel`)** — with an in-process axum mock bridge:
- one inbound row → one `ChannelEvent` with the §5.1 fields, payload and topic;
- each drop rule (§5.3) emits nothing and audits;
- tail replay of the same rows emits once per process and then the kernel-level id is stable;
- `gap: true` advances the cursor and audits without synthesising rows;
- target resolution: null, object, JSON string, bare name, unknown conversation, malformed → the
  §6.2 outcomes;
- content forms: string, `{"text"}`, structured triple, invalid → `DeliveryFailed` before spool;
- spool: insert → receipt; reopen after kill -9 → row survives; flusher retries with the same
  `client_id`; `400` drops; `401` pauses; retention drop audits; queue bound refuses;
- `401`/`5xx`/`timeout` on the read loop keep the driver alive and back off.

**Bridge (L1, `cargo test -p kian-ext-dsh-bridge`)** — temp SQLite per test:
- `401` without/with wrong token; body cap; text validation; unknown conversation `400`;
- long-poll returns on insert or after `wait_ms`; `next_seq` exclusive; `has_more`;
- `POST /v1/send` dedupe by `client_id` (persisted across a restart) returns the same
  `seq`/`message_id` with `deduplicated: true` and creates one row;
- panel timeline includes both directions in `seq` order;
- retention pruning answers `gap: true`; generation change resets;
- loopback-only bind refuses non-loopback; weak token file mode refuses startup.

**Host wiring (L2, `kian-ext-host` tests)**:
- a config declaring `type: dsh` assembles a `dsh` adapter when the crate is present;
- the fail-closed texts for "declared but not contributed" and "contributed but not declared";
- `trusted` and `answer_types` contributions are visible to assembly;
- `dsh check` against a mock bridge prints and exits correctly.

**Plugin (L2, `node --test` against the route handlers with a fake fetch)**:
- `/dsh-kian/api/send` requires the custom header, JSON content type and same-origin `Origin`;
- forwards `client_id`; maps bridge failures to `503` with `retry_safe`;
- `stream` frames `id:`/`data:` and heartbeat comments, and stops on abort;
- token never appears in a response body.

**End to end (L3, documented in `docs/runbook-dsh-kian.md`)**:
1. panel message → kian Router reply → panel bubble, within one hold interval;
2. close DSH → inject `/v1/panel/send` with curl → reopen DSH → queued message and reply visible;
3. stop the bridge → send from the panel fails visibly; kian Router reply while the bridge is down
   survives and arrives after the bridge restarts (spool drain);
4. `kill -9` the kian host → restart → no duplicate panel messages (kernel dedupe);
5. `kian-ext-host dsh check` reports healthy, then unauthorized after a token rotation;
6. the panel shows the bridge-unreachable banner only while the bridge is actually down.

**Status (2026-12-05).** All six rows passed on a real Mac and a real VPS (details in
`docs/runbook-dsh-kian.md` §7): rows 1–5 at the transport level with curl standing in for the panel,
then the plugin was loaded into the DSH desktop profile and the panel halves of rows 1 and 6 were
observed live — one composer round trip through the panel, the right-sidebar mount rendering the
same rows, and the bridge-unreachable banner appearing while the bridge was stopped and clearing
when it returned. Test-level evidence:
`cargo test -p kian-ext-dsh-channel` (16 unit + 13 integration), `-p kian-ext-dsh-bridge` (47),
`-p kian-ext-host` (35 lib + 14 assembly + 7 dsh-check), and `node --test` in `dsh-kian` (20).

**Worker badge (S4, ADR-134).** Kernel: L1 row-shape test and status/code mapping tests, plus an L2
kernel-only serve that answers `404 worker_board_unavailable` while `/healthz` and `/metrics` stay
served (`cargo test -p kian-cli --lib worker_board`, `--test worker_board`). Deployed, on a real
DSH 0.2.2-rc.5 window: the status bar showed `2 online`, matching the board rows of both members;
stopping the `-L 7433` forward (the remote forward for chat left up) turned the badge to
`workers unknown` with the conversation still rendering and the composer usable, and restoring the
forward returned it to `2 online`. The board itself answered 200 through the tunnel at every
sample of a serve restart (the restart is sub-second); immediately after it the rows were
`state: online, declaration_stale: true` from the registry cache and flipped to
`declaration_stale: false` once the workers re-registered — the live-vs-cache split observed
rather than inferred, and the reason no all-offline window appeared (§13.11). Remaining gaps:
the hover/focus member list was not exercised (macOS AX hover is unavailable for this web
content), and no live `draining`/`offline` transition was produced (no draining worker).
`node --test` in `dsh-kian` covers the proxy and badge helpers (29 tests).

## 13. UNVERIFIED and what the L3 run closed (must stay visible)

The 2026-12-05 L3 run is the source of every *closed* claim below; each entry states its status so
a reader can separate what was observed from what is still inference.

1. **DSH plugin packaging on 0.2.2-rc.5** — *closed 2026-12-05.* The plugin installed into the
   desktop profile is loaded as an external bundle: the Kian `sidebar.panellist` entry opens the
   keyed `main` panel, the right-sidebar tab registers and renders the same rows, history backfills
   and live rows stream, and a composer round trip completes. The shell require seed, the bundle
   loader and both mount seams are observed, not inferred from `dsh-side-chat`.
2. **Cross-compilation and VPS deploy** — *closed 2026-12-05.* `cargo zigbuild` produced both
   binaries; the bridge runs as a LaunchAgent on the Mac and `kian-ext-host` is installed on the
   VPS as `/opt/kian/bin/kian`, serving the `dsh` channel.
3. **Electron `Origin` behaviour** — *closed 2026-12-05.* The renderer's same-origin fetches to
   the plugin routes (`history`, `stream`, `send`, `health`) pass the guard's origin check, so the
   renderer sends either no `Origin` or a matching one; a mismatching `Origin` stays forbidden.
4. **Duplicate window on adapter crash** — *open, not observed.* A crash between the spool insert
   and the receipt return can duplicate one message. The 2026-12-05 crash run (`kill -9` with two
   spooled rows) produced no duplicate, so the window is untriggered, not closed; phase 1 has no
   mitigation.
5. **SSH tunnel recovery after macOS sleep** — *open.* Reconnect latency and LaunchAgent
   `KeepAlive` behaviour are assumed from the existing `com.kian.imessage-tunnel`.
6. **Spool durability on the VPS** — *partly closed.* WAL rows survived `kill -9` on the VPS disk
   and drained after restart; disk-full handling is still unverified (the design answers
   `Unavailable` so the kernel outbox owns the retry/park decision).
7. **Router target behaviour without a kernel prompt clause** — *observed 2026-12-05.* The live
   Router passed `{"conversation": "main"}`; `null` and a JSON-encoded string stay accepted by
   design but were not exercised live.
8. **Panel scale** — *open.* SSE and history rendering with thousands of rows are unmeasured.
9. **Answer surface** — *open.* Typed `approve <code>` confirmation through the panel has not been
   run end to end.
10. **Cross-direction cursor exhaustion** — *closed.* The shared-seq cursor rule (§3.2) is covered
    by `a_row_of_the_other_direction_does_not_fake_a_gap` (plus the pruning/gap store tests), and
    the deployed build's journal shows no repeating `cursor gap` audit lines.
11. **Worker badge rendering and its transitions** — *closed 2026-12-05 for the badge rows,* with
    three stated caveats. Observed live: `2 online` matching the board, `workers unknown` with the
    `-L 7433` forward down while chat kept working, and the count returning after the forward came
    back. Not observed: (a) the hover/focus member list — macOS accessibility hover is unavailable
    for this web content and the check would need a physical pointer, so only the collapsed text
    is proven; (b) an all-offline window after a serve restart — the restart is sub-second and the
    registry cache answers `online` with a fresh heartbeat, so the honest states are
    `declaration_stale: true` then `false`, never a fabricated offline; (c) a live
    `online -> draining -> offline` transition, because no worker was draining during the run.
12. **Worker activity rendering and its transitions** — *closed 2026-12-29 for the main-panel
    inspector and the board, partially for the compact badge.* The deployed host returned the
    additive `activity` field; sampling `GET /workers` observed `mac-mini` move
    `online/idle → online/busy → online/idle` during a real delegation while
    `vultr-container-1` read `offline · busy` (a queued reservation inside its queue timeout),
    and steady-state server-loopback latency was ~50 ms on the 825 MB production store. In a live
    DSH desktop window (0.4.1-alpha.1) the Kian main-panel inspector rendered `online · idle`
    for both online workers and switched `mac-mini` to `online · busy` in step with the board.
    Not observed live: the compact right-sidebar badge's busy text (helper tests cover it), an
    `offline · busy` label in the inspector (the live offline-busy row was a `pool.ephemeral`
    worker the panel hides while offline), and a worker `draining` transition.

## 14. Delivery slices

All three slices land in one change (operator requirement: one rollout), but they are reviewable
and deployable in this order:

- **S1 — transport.** `kian-ext-dsh-channel` (adapter, receive/send mappings, spool, driver,
  `dsh check`) and `kian-ext-dsh-bridge` (ABI, queue, dedupe, panel timeline), host wiring in
  `kian-ext-host/src/channels.rs`, L1 + L2 tests. Exit: acceptance L1/L2 rows pass.
- **S2 — panel.** The `dsh-kian` plugin: host proxy routes with the §4.2 guard, client bundle,
  both mounts (app-wide main panel + right-sidebar tab, §4.3), L2 proxy tests. Exit: panel round
  trip against a locally running bridge.
- **S3 — deploy and prove.** Mac bridge + tunnel LaunchAgents and token; VPS binary install (binary
  first, then config); config entries; plugin install; L3 runs; `docs/runbook-dsh-kian.md`,
  `docs/advanced.md` channels section, README pointers, this document and ADR-133 final.
  Exit: L3 rows pass and the runbook records them.
- **S4 — worker badge (ADR-134).** The kernel's `GET /workers` read surface, the plugin's
  `/dsh-kian/api/workers` proxy and the panel badge, plus the second SSH forward. Shares the S3
  deployment; exit: the §12 worker-badge rows pass.

Rollback: remove the `dsh` channel and subscription from `kian.yaml` and restart (the channel
disappears; kernel-owned state is unaffected), unload the two LaunchAgents, uninstall the plugin.
The spool and bridge DB are inert files.

## 15. Change protocol

- The bridge ABI is versioned by `protocol`. Additive optional fields may ship inside protocol 1
  only when both sides tolerate their absence in the same change; a renamed, removed or re-typed
  field, or a changed route meaning, bumps the protocol and the adapter refuses the old bridge.
- A change to §4, §5 or §6 updates this document and the ADR in the same change; a kernel-seam
  change follows ADR-100/103. The worker board (§4.1) is additionally owned by API-CONTRACT §5.6 and
  ADR-134: a change to its route or row shape updates those two in the same change.
- The bridge and the adapter each carry the ABI's sample fixtures as JSON files, and each side
  asserts against its copy, so a renamed field fails a test on both sides.
- This document is the single home for the dsh transport's semantics; the runbook is procedure,
  not contract.
