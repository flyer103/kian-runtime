# ADR-134 — A live worker board read surface on the serve process

- **Status:** proposed (gate review).
- **Date:** 2026-12-05.
- **Related:** [API-CONTRACT §5.6](../API-CONTRACT.md), [WORKER-MODEL §2.1](../WORKER-MODEL.md),
  [CHANNEL-DSH §4](../CHANNEL-DSH.md), [ADR-011](ADR-011-inbound-webhook-plane.md),
  [ADR-109](ADR-109-bundle-runtime-handle.md),
  [ADR-133](ADR-133-dsh-transport-out-of-tree.md).

## Context

The DSH panel (ADR-133) is where an operator watches a kian deployment. It can send and receive
conversation rows, but it cannot answer "are my workers online?".

No inbound surface answers it today:

- `POST /rpc` is session-scoped: every method takes a session id or a run id.
- `POST /ops/rpc` carries exactly one worker verb, `release_worker`, and it is a write.
- `GET /metrics` carries worker *edge counters* (`worker_membership`, `watchdog`) and no
  per-member state; the metrics contract keeps labels bounded, so a worker id cannot be one.
- `kian workers` reads the durable registry from the store. It runs in a process with no live
  worker connection, so its `state` is documented as always `offline` (WORKER-MODEL §1); that is
  honest there and useless remotely.
- `list_workers` is a Router tool: a model-visible turn, not a status read.

The only process that can answer `online`/`draining` is `kian serve`, because membership truth is
the live directory derived from the connection plus heartbeat. The read is therefore a serve read,
not a CLI read.

WORKER-MODEL §9 currently declares "no new event kind, membership table, HTTP route, or metrics
key" as a non-goal. That bullet was written against a *write* surface; this decision is a
display-only read that carries no authority. It narrows the bullet instead of repealing it (see
Consequences).

## Decision

**D1 — one additive HTTP route.** `GET /workers` answers a JSON snapshot
(API-CONTRACT §5.6). The route is always present; the *answer* is gated, so absence is a code an
operator can act on instead of a mistyped-path 404: without an assembled capability bundle it
answers 404 `worker_board_unavailable`, with no `endpoints:`/`workers:` section 503
`worker_board_unconfigured`, and a failed registry read 500 `worker_board_unreadable`. The change
class is additive (API-CONTRACT §9.2): no existing path, method, frame, metrics key or error code
changes.

**D2 — the bundle supplies the data; the kernel names no bundle type.** The route lives in
`server.rs` and reaches the payload through one new `BundleRuntime` method,
`worker_board(&self) -> BoxFuture<'_, Result<Value, WorkerBoardError>>` (ADR-109: this trait is
the kernel's only bundle surface and already carries the read planes). The kernel only frames,
maps the three error variants to status codes and serializes; it resolves no directory, reads no
store and names no execution symbol. `api.rs`, the iron-rule handler module, is untouched.

**D3 — the row is the CLI row, minus what costs a store read.** Response:

```json
{"view":"live","now_ms":1796473571310,"offline_after_ms":90000,
 "workers":[
   {"id":"mac-mini","state":"online","last_seen_ms":1796473571290,
    "protocol_version":7,"description":"macOS worker",
    "capabilities":["exec"],"agents":[{"name":"dsh"}],
    "declaration_stale":false}
 ]}
```

- Row fields: `id`, `state` (`online | draining | offline`), `last_seen_ms` (server clock),
  optional `protocol_version` and `description`, `capabilities`, `agents` — the
  `kian workers --json` row shape minus `bound_session`/`bound_thread`. Those two need a store
  projection per request and stay CLI/Router-only in v1 (a non-goal here).
- `declaration_stale: bool` is true when the display fields came from the durable registry cache
  instead of a live accepted declaration.
- `view: "live"` names the shape, so a later durable view could be added without ambiguity.
- `now_ms` is the server's clock at the sample. A client computes age from it and never from its
  own clock.

**D4 — the state is a liveness overlay and is never authority.** `state` is the existing pure
`member_state(snapshot, now_ms, offline_after_ms)` over the live directory. A registry-only id is
`offline`; after a serve restart every worker is `offline` until it re-registers (WORKER-MODEL §2).
Admission, routing, busy checks and release eligibility keep reading the live directory directly —
nothing here moves an authority decision onto the read plane.

**D5 — read-only, no auth change, no new observability surface.** The route writes no inbox row,
event, wake or execution fact and reads no event stream; it adds no metrics key. Its one durable
read is the same indexed `endpoint_registry` projection `list_workers` already performs (O(members),
never O(store bytes)), which is why a 10 s poll needs no cache. It inherits v0's trust
boundary (API-CONTRACT §2.4): no authentication, loopback plus the deployment boundary. It exposes
worker ids, descriptions, capabilities and agents — the same class `/metrics` and `list_workers`
already expose to the same principal, and never a token or a prompt.

**D6 — the panel consumes it through the DSH plugin proxy.** `GET /dsh-kian/api/workers`
(CHANNEL-DSH §4.1) fetches `GET /workers` on `kian_url` (default `http://127.0.0.1:7433`, a second
SSH forward) behind the same request guard; the bridge token is not involved. The panel renders a
10 s badge with counts and a hover list, and `unknown` when the proxy or the tunnel is down — never
a fabricated zero.

**D7 — slices (one change, as with ADR-133).** S1 kernel read surface and tests; S2 plugin proxy
and badge with tests; S3 deployment forward, runbook and L3.

## Adversarial review

| Worst point | Consequence | Answer |
|---|---|---|
| serve restarts between two samples | every row reads `offline` until re-register | honest: last-seen ages grow, no fabricated `online`; WORKER-MODEL §2.1 states it |
| clock skew between the Mac and the VPS | a badge age looks wrong | state is computed only on the server; `now_ms` is that server's sample time; the client subtracts nothing from its own clock |
| a worker flaps between two 10 s samples | the badge once shows a stale state | the popover shows sample age; the badge claims a sample, not a stream; no smoothing |
| the tunnel or kian is down | the proxy answers 503 | badge `unknown` with the reason; the chat path (bridge 7421) is independent and unaffected |
| `kian_url` is unset or wrong | the proxy has no valid target | the plugin answers 503 naming the config key; it never retries into a wrong host |
| a kernel-only build (no `superagent:`) | the path is 404 | the plugin maps 404 to `unknown`/not-configured, never to zero |
| someone mistakes the read for authority | a scheduler consumes it | display-only is stated here and in WORKER-MODEL §2.1; membership and bind decisions read the live directory in-process |
| the tunnel widens exposure | worker ids and descriptions cross the Mac boundary | same owner and UID boundary as the bridge token; no tokens, no prompts; CHANNEL-DSH §8 records it |
| poll amplification | many windows, 10 s each | in-memory O(members) per request, no store read, no cache needed; the bound is stated in API-CONTRACT §5.6 |
| clients break on new keys | additive drift | additive only; `view` names the shape; API-CONTRACT §9.2 rules apply |

## Alternatives considered

- **The panel derives worker state from `/events`.** Worker membership writes no event
  (WORKER-MODEL §2: membership transitions write no membership event history), so the panel would
  infer liveness from thread/turn rows — a projection that drifts and replays history for a status
  badge. Rejected.
- **The Router pushes `list_workers` on a timer.** Spends model turns on observability, is
  non-deterministic, and mixes status into the conversation. Rejected.
- **The plugin shells out to `kian workers` over SSH.** The CLI reads the durable cache, so it
  cannot answer `online`; it also couples the panel to CLI text and needs a second remote path.
  Rejected.
- **`list_workers` on `POST /ops/rpc`.** The ops plane is the operator *write* plane (`wake_now`,
  `release_worker`, …); a polling read there grows the JSON-RPC catalog and its plumbing for no
  gain. Rejected in favour of one GET.
- **Per-worker gauges on `/metrics`.** Ids are not bounded labels, and a panel would still need a
  scrape. Rejected.
- **Make the CLI board live.** The CLI process has no worker connection; "live" there can only be
  a lie. Rejected.

## Consequences

- The API surface grows by one path (permanent, additive). API-CONTRACT §1, §2.4, §5.6 and §10.2
  are updated.
- WORKER-MODEL §9's "no new HTTP route" bullet is narrowed to "no new write route"; §2.1
  records the read plane and its lack of authority.
- One more Mac-to-VPS SSH forward (`-L 7433`) and one more operator step in the DSH runbook; a
  tunnel failure now has a visible, inert symptom (an `unknown` badge).
- The plugin grows one route and one badge; the panel still has no authority surface (no release,
  no interrupt).
- The kernel gains one trait method: every `BundleRuntime` implementation (today one) must answer
  it, and the compile error is the reminder.

## Non-goals

- History, charts, sparklines, per-worker CPU or load, alerting, push notifications.
- Release, kill or drain from the panel (writes stay in the CLI and the ops plane).
- `bound_session`/`bound_thread` in v1 (the CLI and `list_workers` own that projection).
- A worker SSE stream; 10 s polling is the whole contract.
- Authentication, mTLS or per-operator identities (the v0 boundary is unchanged).
- Any change to `kian workers` (durable view) or to `list_workers` (model view).
- Multi-Router or multi-deployment aggregation.

## Slices

| Slice | Scope | Exit |
|---|---|---|
| S1 | API-CONTRACT §5.6; `BundleRuntime::worker_board` + `WorkerBoardError`; the `SuperAgentRuntime` impl over `RemoteExecServices.workers`; the `server.rs` route and status mapping | L1 row test and status/code mapping tests, an L2 kernel-only serve answering 404 `worker_board_unavailable`, the populated board against the real bundle host in the kian-ext tree; `docs_map` |
| S2 | the dsh-kian host route, the client badge and tests | `node --test`; the guard and the 503 mapping covered |
| S3 | the second `com.kian.dsh-tunnel` forward, the runbook, L3 | badge counts match the Router answer; a stopped tunnel reads `unknown`; a serve restart shows all offline and then online again |
