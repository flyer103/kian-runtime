# Kian — capability and usage guide

> The full capability list and the usage recipes: the super-agent bundle, channels, bundle policies,
> the task board, BYOM endpoints, postgres, the embedded SDK, the harness bridges, tool permissions,
> hook plugins, agent memory, the read model, scheduled turns and the operator surfaces.
>
> Semantics live in the contract ([SPEC.md](SPEC.md)) and the blueprint
> ([DESIGN.md](../design/DESIGN.md)); the normative sub-contracts are under [design/](../design/).
> The five-minute path is the [README quickstart](../README.md#quickstart).

## What ships

- **Audit by construction** — the append-only event stream is the only truth; replay is
  byte-identical and `session export` produces a replayable audit package.
- **Cost as an invariant** — model request bytes are persisted before send, history is never
  rewritten, and cache-prefix stability is observable (`compact` is the only deliberate break).
- **Bounded recovery** — pure error classification plus a caller-owned policy table, with one-shot
  guards and token/wall-clock budgets.
- **Human-in-the-loop by design** — a tool call can be deferred for approval (`permissions: ask`):
  the drain ends `awaiting_input` without holding a lease, the pending call is derived from the
  stream, and the answer is a durable control row that resumes the same turn — same prefix bytes,
  no lost work if the answer arrives after a restart.
- **Multi-replica safety** — epoch fencing + `expectedSeq` CAS reject stale writes; sqlite by
  default, postgres for replicas (`KIAN_PG_URL`).
- **Super-agent bundle** — Router/Worker over Thread delegation, event subscriptions,
  evidence-gated completion, and channel output policies — all outside the core.
- **Real channels and intake economics** — GitHub (webhook + poll) in tree, plus the out-of-tree
  WeChat iLink (best-effort long-poll, QR login), Lark and iMessage transports installed by the
  extension host — two-level admission
  filtering, Inline/Spill shaping, Chain of Recall, and untrusted-input marking.
- **Bundle policy layer** — speak-rules, delegation Mandate, bounded outbox retry, policy
  versioning/drift marking, and the `kian tickets` stage board.
- **Scheduled turns** — declarative `superagent.cron` schedules execute as ordinary durable turns
  (resident, or a detached per-firing git worktree), with a durable slot cursor, DST-correct
  next-fire math, misfire coalescing, disk guards and a `kian-ext-host cron list|run-now|logs|rm` surface.
- **Declarative jobs** — `superagent.jobs` declares a plan of capability-addressed steps:
  a trigger starts a run (an ordinary durable session), one child session runs each step, text
  artifacts move by reference, each step is proven by the evidence gate, delivery is the channel
  adapter's receipt, and a failed run raises an alert run — with `kian-ext-host job list|status|run|cancel`
  ([JOB-MODEL](../design/JOB-MODEL.md)).
- **Durable worker binding** — each delegated worker session is bound 1:1 to one `kiand`
  worker (Router-chosen from the worker catalog, recorded as additive event bytes,
  re-derived from the stream): worker restarts, migrations and server reboots keep the
  binding; a busy or unknown worker refuses honestly, and `kian workers release <id>` closes a
  thread that ended `interrupted`/`failed` (or the bounded reclaim does) so a dead thread can
  never leak the slot ([ADR-035](../design/decisions/ADR-035-worker-release-and-idle-reclaim.md)).
- **Runtime worker membership** — workers join and leave a running server without config edits
  or restarts: `kiand --register-to` authenticates on a private listener (shared token or
  per-worker enrollment) and the connection becomes the command route; commands queue durably per
  worker id while one is offline, `list_workers` exposes the live catalog including an
  worker-declared capability list, and join/leave never changes a prompt byte.
- **Worker filesystem tools** — `fs_list`/`fs_read`/`fs_write` execute on the **bound worker's**
  machine (its `--workspace-root`, a lexical path guard, 1 MiB bounds) with the same schemas and
  result shapes as the local built-ins; the durable queue, 1:1 binding and no-failover rules are
  unchanged (KiandProto v2, [ADR-023](../design/decisions/ADR-023-worker-fs-tools.md)).
- **Hook plugins** — operator-trusted sidecars extend the harness at the admission, tool and
  settlement boundaries ([PLUGIN-SPEC](../design/PLUGIN-SPEC.md), [ADR-028](../design/decisions/ADR-028-harness-hook-plugins.md)):
  observe every port, deny a side effect before it happens (`tool/pre`), gate `completed`, with
  per-dispatch deadlines, digest-pinned spawns, quarantine and fail-closed defaults — in any
  language that speaks newline-delimited JSON on stdio.
- **Agent memory (notes + dreaming + creation-time injection)** — the memory session's drain reads
  a bounded transcript range and appends `memory/note` events (claims with provenance and
  verification state); `kian memory create/dream/list/show/verify` plus the read-only
  `kian memory search|map` views over the notes. New sessions can open with a
  bounded, verified-only memory index injected once at creation (`memory.session`, config-gated,
  byte-identical when off).
- **Read-model serving form** — versioned unchanged/delta projection reads, resumable SSE
  (`Last-Event-ID`), verified snapshots + tail replay, materialized operator views, opt-in
  export-only archive, and an explicit-allowlist fan-in stream — all disposable projections;
  the event stream stays the only truth.
- **Operator surfaces and SDK** — inspect/replay/export/tickets/board/tasks/usage-stats/cost/workers,
  `/metrics`, and a frozen wire-only `kian-sdk`.
- **Model-neutral and self-hostable** — any OpenAI-compatible provider or gateway; one Rust
  process plus embedded sqlite is the whole system, with no hosted service required.


## Super-agent bundle (Router / Worker)

The super-agent reference architecture is a *bundle* over the core, never a core capability: a
resident Router session judges incoming events, dispatches work to Worker sessions over Thread
delegation, and the worker's completion must pass the evidence gate before the Router delivers.
On top of the quickstart config (same provider), enable the bundle and define its templates:

```yaml
plugins: ["openai-compat", "local-tools", "superagent", "remote-exec"]
agents:
  router:
    id: router
    model_slots:
      router: { provider: deepseek, model: deepseek-flash }
    tools: ["spawn_worker", "reply", "deliver_structured"]
  worker:
    id: worker
    model_slots:
      main: { provider: deepseek, model: deepseek-flash }
    tools: ["fs_list", "fs_read", "fs_write", "exec"]   # fs_* run on the bound worker (v2)
superagent:
  router: { session_id: "00000000-0000-0000-0000-000000000001", agent: router, slot: router }
  worker: { agent: worker }
  channels:
    mock-im: { type: mock-im }
  subscriptions:
    - { channel: mock-im, match: always, route: router }
endpoints:
  - { id: dev-box, addr: "127.0.0.1:7401", queue_timeout_ms: 30000, offline_after_ms: 5000 }
```

With the server running:

```bash
cargo run -p kian-bin --bin kian -- mock-channel-send mock-im --text "deploy please"
curl -s localhost:7433/metrics | jq .superagent   # evidence / subscription / channel counters
```

To delegate to named agents, add a roster: each entry points at an `agents:` definition, and
`tools_allow` narrows the child's tools to exactly the intersection with that definition's
`tools:` (see DESIGN §4.8 and MULTIAGENT-MODEL §7.3). The Router's `spawn_worker` then accepts
`agent`, `task_key` and `output_schema`:

```yaml
superagent:
  roster:
    - id: researcher
      description: Finds and cites sources
      agent: researcher            # an entry in agents: with its own model slots
      mandate_template: { scope: read-only research, strength: inferred }
      tools_allow: ["fs_read"]     # the child sees only these tools
```

```bash
cargo run -p kian-bin --bin kian -- agents   # list the delegation roster
```

## Channels (GitHub, Lark, WeChat, iMessage, DSH)

Channels admit external events into subscriptions. `type: github` mounts the `POST /webhooks/github`
receiver; the topic-mapping table doubles as the receive allowlist. The same channel can poll with
`since` cursors instead of receiving webhooks.

```yaml
superagent:
  channels:
    github:
      type: github
      github:
        topics: { "flyer103/kian-runtime": "kian-repo" }   # owner/repo → topic; also the allowlist
        send: true                                  # reply half; requires KIAN_GITHUB_TOKEN
        webhook: { max_body_bytes: 1048576 }        # mounts POST /webhooks/github
    lark-im:                                    # out of tree: claimed by the kian-ext host
      type: lark
      lark:                                     # opaque to the kernel (ADR-100/101)
        topics: { "oc_xxxxxxxxxxxxxxxx": "team-im" }
        poll_interval_ms: 2000
    wechat:
      type: wechat
      wechat:
        topics: { "oXXXX@im.wechat": "wechat" }     # sender → topic; also the allowlist
        credentials_file: ./.state/wechat-credentials.json   # written by `kian-ext-host wechat login`
    imessage:
      type: imessage
      imessage:
        bridge_url: "http://127.0.0.1:7420"          # the Mac bridge, over an SSH -R / mesh VPN
        topics: { "+14155551212": "imessage" }       # handle → topic; both allowlists
        attachments: metadata                         # metadata (default) | bytes (needs media:)
        voice: false                                  # true = outbound voice replies (needs media: + artifacts:)
    dsh:                                          # out of tree: claimed by the kian-ext host
      type: dsh
      dsh:                                        # opaque to the kernel (ADR-100/133)
        bridge_url: "http://127.0.0.1:7421"        # the Mac bridge, over an SSH -R
        topics: { "main": "dsh" }                  # conversation → topic; both allowlists
        state_dir: /srv/kian/.state/dsh            # the adapter's send spool (SQLite)
        poll_timeout_ms: 25000
        request_timeout_ms: 15000
        spool_retention_days: 7
```

`type: lark` is one of the four channels the kernel no longer ships (`lark`, `wechat`,
`imessage`, `dsh`): the Feishu/Lark transport lives
in the `kian-ext` workspace and is claimed by its extension host, so the entry is assembled only
when the server starts through `kian-ext-host serve`
([ADR-101](../design/decisions/ADR-101-lark-transport-out-of-tree.md));
with the kernel binary alone the entry is inert and assembly refuses it. Credentials stay env-only
(`KIAN_LARK_APP_ID` / `KIAN_LARK_APP_SECRET`, fail-closed), the channel is untrusted by default, and
the kernel keeps admission, dedupe, receipts and the outbox.

`type: wechat` is another: the adapter and the QR login flow live in `kian-ext-wechat`, so the
`wechat:` block above is opaque to the kernel and the entry is assembled only through
`kian-ext-host serve`. The kernel keeps admission, dedupe, the `channel/delivered` receipt, the
outbox and routing ([ADR-102](../design/decisions/ADR-102-wechat-transport-out-of-tree.md)); the
login is `kian-ext-host wechat login` (the kernel binary has no `wechat` subcommand), and the
credential file it writes is the same `0600` JSON file described below.

`type: wechat` is **best-effort by contract**: one long-poll loop per channel over Tencent's
reverse-documented iLink Bot API (~35 s server hold), text-only receive, and reply-only sends that
echo the latest inbound `context_token` — so it cannot message a user who has not messaged the bot
first. A stale token (`errcode -14`) pauses that channel and resumes when the credential file
changes ([design/CHANNEL-WECHAT.md](../design/CHANNEL-WECHAT.md)).

`type: imessage` needs a Mac signed into a dedicated Apple ID running
`kian-imessage-bridge` (Full Disk Access + Automation → Messages, `imsg` ≥ 0.14), because iMessage
has no API — the message must land on that Mac's `chat.db`. The adapter long-polls the bridge's loopback ABI;
the bridge's `participants` list keeps non-allowlisted conversations from leaving the Mac. An inbound
attachment arrives as `[image]`/`[attachment]` marker text plus its name, MIME type and size in the payload.
With `attachments: bytes` (which needs a `media:` section) the adapter also fetches image and audio items
through the bridge and hands them to the media edge, so their transcripts join the text; the bytes
never enter the event log ([ADR-064](../design/decisions/ADR-064-imessage-attachment-bytes.md)).
A row is admitted whole: while `chat.db` is still appending one message's attachments the adapter
holds its read position just before that row (at most five seconds) instead of admitting the
attachments that already arrived, so a burst of photos becomes one input with all of them. A row
that never settles is admitted with what arrived plus an audit line, and a row over the eight-item
media cap loses the excess items with an audit line
([ADR-070](../design/decisions/ADR-070-imessage-multi-attachment-settling.md)).
An inbound voice note is an ordinary audio item on that path even though the Mac records it with no
MIME type (`Audio Message.caf`): the bridge types it from the filename, so the transcript joins the
text like a photo's does ([ADR-078](../design/decisions/ADR-078-imessage-inbound-voice-transcription.md)).
With `voice: true` the channel also *speaks*: the Router gains a `reply_voice` tool and a spoken
reply arrives as a native voice message where the Mac allows it, an audio attachment otherwise
([voice replies](#voice-replies-outbound), [ADR-067](../design/decisions/ADR-067-imessage-voice-io.md)).
`type: imessage` is the third out-of-tree transport: the adapter lives in `kian-ext-imessage`, so
the `imessage:` block above is opaque to the kernel and the entry is assembled only through
`kian-ext-host serve`. The kernel keeps admission, dedupe, the `channel/delivered` receipt, the
outbox and the untrusted policy, and `voice: true` still mounts `reply_voice` on the Router
([ADR-103](../design/decisions/ADR-103-imessage-transport-out-of-tree.md)). The read-only preflight
is `kian-ext-host imessage check` ([design/CHANNEL-IMESSAGE.md](../design/CHANNEL-IMESSAGE.md),
[docs/runbook-imessage.md](../docs/runbook-imessage.md)).

`type: dsh` makes a DeepSeek Harness panel a channel endpoint, iMessage-shaped but with no Apple hop:
a `dsh-kian` panel in the DSH desktop app talks to the Mac `kian-dsh-bridge` daemon (loopback ABI),
which the server reaches over the same kind of SSH remote-forward. The bridge owns the durable queue,
so a closed DSH neither fails a send nor blocks an inbound message: messages queue on the Mac and
appear when the panel reopens. The adapter itself is store-and-forward — `send()` returns a receipt
once the text is durably queued in its spool and a single flusher drains the spool over the bridge,
retrying with the same `client_id`, so a bridge outage degrades into a delay instead of a loss. The
channel is **trusted** (the only sender is the owner's own panel; the boundary is the macOS account,
the loopback bind and the `0600` token) and answer-capable, so an owner can type `approve <code>` in
the panel to answer a pending ask. The fourth out-of-tree transport: the adapter lives in
`kian-ext-dsh-channel` and the daemon in `kian-ext-dsh-bridge`, so the entry assembles only through
`kian-ext-host serve`; the kernel keeps admission, dedupe, the `channel/delivered` receipt, the
outbox and routing ([ADR-133](../design/decisions/ADR-133-dsh-transport-out-of-tree.md), the
four-segment topology). The read-only preflight is
`kian-ext-host dsh check` ([design/CHANNEL-DSH.md](../design/CHANNEL-DSH.md),
[docs/runbook-dsh-kian.md](../docs/runbook-dsh-kian.md)).

Credentials are **env-only** (`KIAN_GITHUB_TOKEN`, `KIAN_GITHUB_WEBHOOK_SECRET`,
`KIAN_LARK_APP_ID`/`*_SECRET`, `KIAN_IMESSAGE_BRIDGE_TOKEN`, `KIAN_DSH_BRIDGE_TOKEN`) and absent
values refuse to start
when the capability is configured
— with one deliberate exception: the WeChat token is *issued* by a QR scan, so it lives in the
local `0600` credential file named by `wechat.credentials_file`, never in an env var or
`kian.yaml` ([ADR-018](../design/decisions/ADR-018-wechat-ilink-channel.md)). The webhook receiver
verifies before it parses (size cap → content-type → HMAC constant-time
compare → rate limit), and real channels are untrusted-by-default. 

## Bundle policies (speak-rules, Mandate, outbox, policy version)

A few config-first policies sit between the Router and the outside world:

```yaml
superagent:
  im: { reply_units: 300 }                            # IM reply budget (default 300)
  speak_rules:
    - { channel: issue-github, when: result-ready }   # whether-to-send gate
    - { channel: phone, when: outcome-only }          # results + decisions, no ack
  mandate:
    scopes:
      worker: "draft a triage comment; never post unless DRY_RUN=0"
  outbox: { max_attempts: 6, backoff_cap_ms: 60000 }  # bounded delivery retry
  policy: { version: "2026-11-04.1", notify_live: false }
```

- **IM reply budget** (`superagent.im.reply_units`, default 300) caps a normal channel reply at
  that many units (a CJK character counts one; a Latin word counts one). The Router's judge prompt
  renders the same number, so the model is told what the policy enforces; the watchdog's
  `escalate` shares it. A `详情` reply is still delivered whole.
- **Speak-rules** (`{channel, when, per_topic_ack?}`, one condition per channel, first match wins)
  gate `reply` and `deliver_structured` over the closed vocabulary `always | ack-first-only |
  decision-needed | result-ready | outcome-only | never`. A suppressed send is an honest tool error
  naming the condition, an audit line and a counter — no send means no `channel/delivered`.
  `outcome-only` is the phone shape: results and decisions go out, the dispatch acknowledgement
  after `spawn_worker` does not, so a delegated task reaches the person once — when the outcome is
  ready. The acknowledgement slot belongs to the execution hold (one per dispatch) and is never
  persisted.
- **Mandate** is the immutable delegation authority object, carried verbatim into `thread/started`
  and revalidated before follow-ups ([ADR-012](../design/decisions/ADR-012-delegation-mandate.md)).
- **Outbox** is a disposable projection over send intent + delivery receipt; retries are bounded
  and a parked delivery names its conversation on the stage board.
- **Policy version** renders as a `[policy <label>]` header; boot-time drift is marked without
  rewriting live sessions.

## Delegation task board (kian board / kian tasks --all)

Every `spawn_worker` delegation is a task with a derived identity. The board is the read-only
operator surface over those tasks — one row per task, derived from the committed wrapper plus the
child's own stream (never from prose), served from the materialized `task_board` view when fresh
and from the honest full-stream derivation otherwise (identical output either way):

```yaml
superagent:
  board:
    enabled: true      # default false: no view published, verbs refuse with exit 2
    gating: true       # P4: the depends_on/group spawn arguments, readiness gating and the
                       # multiagent audit key groups (default false: P3 bytes exactly)
```

```console
$ kian board --db kian.sqlite
TASK_ID                               ASSIGNEE   ATTEMPT                OUTCOME              STATUS       GATE   EVIDENCE                  READY
8d810f2b-a34f-5188-81fb-3611c2489591  -                1     completed_verified         completed     pass   pass@6 (derived)          yes
4e69aaa3-4650-5b49-b37e-5b9a01ac212f  -                1           outstanding       outstanding   absent   -                          no

$ kian tasks --all --db kian.sqlite --json   # the same rows, flat / as {now_ms, version, tasks}
```

`kian tasks` without `--all` refuses with usage (there is no filtered task surface in v1); both
verbs write nothing — no events, no inbox rows, no view updates.

## BYOM execution endpoints

The cloud loop can execute commands on a remote endpoint daemon (`kiand`) over a durable queue:

![kian: a kiand worker daemon on another workspace receives the delegated command and the file appears there, not on the server](assets/byom.gif)

**What the recording shows.** A `kiand` daemon started with a different workspace root; one event
goes in, the Router delegates to that worker, and the command it runs appears in the worker's
directory — not in the server's. ([replay the cast](assets/byom.cast))

```bash
cargo run -p kiand -- --listen 127.0.0.1:7401 --heartbeat-ms 1000 --workspace-root .
```

A worker session's `exec` runs commands on its bound worker; since KiandProto v2 its
`fs_list`/`fs_read`/`fs_write` do too, resolved under that worker's `--workspace-root` (default: the
daemon's working directory; the server's local fs tools are not used for a bound session). The
worker surface is text-only with a 1 MiB read/write bound; a larger body or a `..` path is an
honest tool error.

Rows are at-least-once with command-id dedupe; an offline endpoint parks work durably, a restarted
daemon reconnects and drains it, and the queue timeout is an honest `Timeout` — never a fake
success. The heartbeat watchdog admits a durable health input to affected worker sessions.

#### Durable worker binding (per session)

`endpoints:` is also the worker catalog: each entry gains an optional human `description` the
Router sees when picking a machine, and each delegated worker session is bound **1:1** to exactly
one worker for its whole lifetime
([ADR-020](../design/decisions/ADR-020-durable-worker-binding.md)).

```yaml
endpoints:
  - id: mac-mini
    addr: "127.0.0.1:7401"
    description: "local macOS dev machine — repo checkouts, cargo, git"
  - id: vultr-builder
    addr: "10.0.0.7:7401"
    description: "linux builder — docker, long builds"
```

Whenever worker membership is on (any `endpoints:` entry or a `workers:` section), the Router must
name one on every spawn —
`spawn_worker {"task": "run the release build", "exec_worker": "vultr-builder"}` — and the choice
is recorded as additive `exec_worker` bytes on the delegation (both sides' `thread/started`), then
re-derived from the stream on every restart: the worker's `exec` routes only to its bound daemon
across worker restarts, migrations (same id, new address) and server reboots, with no rebind and no
failover to another machine. A busy or unknown worker refuses the spawn honestly before any side
effect — the refusal names the owning session. There is no single-worker default: the argument is
required as soon as membership is on (a schema that depended on how many workers happen to be known
would change bytes when one joins), and with no workers configured the feature is off and the
argument is refused ([ADR-020](../design/decisions/ADR-020-durable-worker-binding.md),
[WORKER-MODEL.md](../design/WORKER-MODEL.md)).

A thread that ended `interrupted`/`failed` is resumable and keeps holding the worker — so it is
closed explicitly or after a bounded grace, never leaked forever. `kian workers release <id>` does
it now: one atomic claim + `session/ended{cancelled}` batch preserves the earlier honest end,
frees the slot, and makes the thread terminal (it can never resume into the slot a newer thread
holds). The same close runs automatically when the thread has been idle-ended for
`workers.release_after_ms` (default five minutes, `0` disables). A running thread, a thread with
any unconsumed input row (eligible or future-ineligible), or a worker still owing a queued command
refuses the release honestly
([ADR-035](../design/decisions/ADR-035-worker-release-and-idle-reclaim.md)).

```bash
kian workers release mac-mini --reason "interrupted task, freeing the slot"
kian workers release mac-mini --json     # {"worker": ..., "outcome": "released"|"already_released", ...}
```

#### Runtime worker membership (workers join/leave without a restart)

Workers can also register themselves at runtime — no `kian.yaml` edit, no `kian serve` restart
([ADR-021](../design/decisions/ADR-021-runtime-worker-membership.md), the contract is
[WORKER-MODEL.md](../design/WORKER-MODEL.md)):

```yaml
workers:                       # absent = dynamic membership off (byte-identical)
  listen: "127.0.0.1:7400"     # private bind only (loopback/RFC1918/CGNAT/ULA)
  token_env: KIAN_WORKER_TOKEN # env-only shared token; the value never lives in the file
```

For per-device credentials, enroll workers by id (ADR-031); the worker declares its capabilities on `register` (ADR-032):

```yaml
workers:
  listen: "127.0.0.1:7400"
  enrolled_only: true          # only listed ids; forbids the shared token
  tokens:                      # id -> env var name (values stay env-only)
    iphone: KIAN_IPHONE_TOKEN
    mac-mini: KIAN_MAC_MINI_TOKEN
  queue_timeout_ms: 600000     # backend-level bound (global; see WORKER-MODEL §4)
  queue_max_redrives: 1        # re-drive retries before an unacknowledgeable row is abandoned
  queue_redrive_grace_ms: 5000 # postpone a re-drive that would race a running execution (ADR-037)
  release_after_ms: 300000     # idle-ended thread freed after 5 min; 0 = explicit release only
```

```bash
export KIAN_WORKER_TOKEN=...   # unset/blank refuses server startup (fail-closed)
# on the worker machine (reach the listener over an SSH tunnel or Tailscale):
cargo run -p kiand -- --register-to 127.0.0.1:7400 --endpoint-id mac-mini \
  --description "local macOS dev machine" --workspace-root . \
  --capability exec --capability fs          # registers over KiandProto v7; capabilities
                                            # and probed agents are cached for list_workers
kian workers                   # read-only operator view: id, state, capabilities, agents, bound session
```

Joining makes the worker spawnable immediately (`list_workers` shows it `online`); leaving —
graceful `bye` or `kill -9` — marks it offline within `offline_after_ms`. Commands for a
known-but-offline worker park durably and run when it returns; an unknown id is refused naming the
known ids. Static `endpoints:` pins and dynamic workers share one catalog (a colliding id is
refused), and membership changes never touch a prompt or tool-schema byte.

Reaching a server on another machine: the listener accepts only a private bind, so a laptop reaches
a remote `kian serve` through an SSH tunnel (`ssh -N -L 7400:127.0.0.1:7400 <server>`, then
`--register-to 127.0.0.1:7400`) or over Tailscale — its `100.64.0.0/10` addresses are in the
private set. The enrolled example above uses the per-worker variables instead of the shared
`KIAN_WORKER_TOKEN`. `workers.allow_public: true` exists as an explicit escape hatch, but it exposes
a command-execution surface under the shared token (or an enrolled worker's own token); a tunnel is
the supported shape. A worker on the server itself is an ordinary static `endpoints:` pin (kian
dials it, so it needs no token), and the local worker's `--description` is what the Router sees in
`list_workers` when it picks a machine.

#### Worker-delegated local agents (KiandProto v7)

A worker can also run its **own** coding agents: `kiand` probes the adapters installed on its
machine at startup and declares the ones whose `--version` answered. A bound worker session then
calls `agent_run` (synchronous), `agent_start` (the async pair, with the existing `stop`),
`agent_status` (the latest operational progress of a job) or `agent_list`; the wire carries a
name, a prompt, a working directory, a kill bound and — since v5 — an optional resume handle and an
optional queue priority. It never carries argv, flags, environment or a model, so launch policy
stays on the worker
([ADR-125](../design/decisions/ADR-125-worker-delegated-local-agents.md),
[ADR-128](../design/decisions/ADR-128-worker-agent-bounds-progress-resume.md),
[WORKER-MODEL.md](../design/WORKER-MODEL.md) §4.6).

```yaml
# kiand.yaml on the worker machine
endpoint_id: mac-mini
register_to: "127.0.0.1:7400"
workspace_root: .
dedupe_max_entry_bytes: 8388608      # cached-result bound; never below one KiandProto frame
agents:
  bins:
    codex: /opt/homebrew/bin/codex   # override the PATH lookup for one adapter
  disabled: [kimi]                   # skip both the probe and dispatch for one adapter
  env_passthrough: [ANTHROPIC_API_KEY]  # non-empty = env_clear + PATH/HOME/TMPDIR/LANG + these
  models:
    claude: claude-sonnet-4-5        # per-adapter --model / -m
  max_concurrent:
    kimi: 1                          # per-adapter dispatch slots (default 1)
  timeout_ms: 1800000                # default run bound (the worker's kill bound)
  probe_timeout_ms: 5000             # bound for one `--version` probe
  policy:                            # optional static gate, applied at dispatch
    allow: [claude, codex]           # adapters this machine may run (absent = all declared)
    cwd_roots: ["/Users/me/work"]     # a run's cwd must resolve inside one of these
    max_timeout_ms: 600000           # hard cap; a larger request is refused, never shortened
```

```bash
# the worker machine: probes each adapter once, then declares what answered
cargo run -p kiand -- --config kiand.yaml
# the server machine: the cached declaration
kian workers --json | jq '.workers[] | {id, agents}'
```

The closed adapter set is `codex`, `claude`, `dsh`, `hermes`, `kimi`, `pi`; a declaration is evidence
of a successful probe, not authority, and an undeclared adapter is refused at call time with a hint
to read `agent_list` (a static `endpoints:` pin declares none and refuses every run). Each run is
one ordinary tool result — the worker's answer, its exit code, `timed_out`, at most the last 4 KiB
of stderr, a `session_id` when the CLI reported one, `usage` when it could be observed and
`partial` when a killed run still produced text. A caller resumes by passing that `session_id`
back to a later `agent_run`/`agent_start`; the resume is a new command on the **same** worker
and the same CLI session, never a kian session and never a cross-worker migration. Progress is
best-effort telemetry read through `agent_status`, never model context; there is no event mapping
and no steering a live run ([HARNESS-BRIDGE.md](../design/HARNESS-BRIDGE.md) §0). A live run can be
killed (`stop`, an expired `agent_run` wait, or an abandoned `agent_status`) — the worker kills the
process group and reports `cancelled: true` ([ADR-130](../design/decisions/ADR-130-interrupting-a-worker-agent-run.md)).

For an operator-visible long run, a worker starts work with `agent_start` and then **ends its
turn**; the worker session parks as `awaiting_input` (resumable) and resumes with the
`async_result` when the job completes. The runtime also parks a wait-only turn whose tool calls are
solely `agent_status` for that worker's still-pending `agent_start` jobs, so a wait-only polling
turn parks instead of spending another iteration; a turn that also performs other work is not
wait-only and keeps its iteration cost. `agent_status {"job_id": "...", "wait_ms": 15000}` remains
available for one snapshot (`wait_ms` is bounded by 30000 and returns early when the job's status
or progress object changes). Each call is an ordinary tool result in the worker's session stream,
so a read surface such as the DSH panel can display the progress phase and text without exposing
the worker's private reasoning. Set `timeout_ms` on `agent_start` for long implementations: it is
the worker-side kill bound and also lets the server size the async execution wait to the run. When
omitted, the server allows the agent default (30 minutes) instead of deriving the wait from
`workers.queue_timeout_ms`.

A worker with a live `agent_start` job does not become terminal when its loop settles or stops:
it parks as `awaiting_input` (resumable) without writing `thread/completed` or a parent report.
The arrived `async_result` input resumes the same worker session and wakes it to continue, so a
multi-step implementation need not complete inside the iteration that started the job. Keep
`drain.max_iterations` sized for the worker's research and implementation turns. Lifetime loops
with at least three allowed turns reserve a wrap-up window: a synthetic budget notice asks the
model to stop exploring and checkpoint its work, the last allowed turn has tools disabled and must
produce a final report, and four identical tool turns in a row (three no-progress comparisons)
trigger the same report early; at most four final-report turns follow the final notice, and tools
do not return once it is issued
([ADR-138](../design/decisions/ADR-138-worker-budget-wrap-up-and-wait-parking.md)).

A worker that sets `agents.policy` refuses a run before starting anything: the adapter is not
allowed, the working directory is missing or outside the roots, or the requested bound exceeds the
cap. The refusal is a settled result with a closed `refused.code`, surfaced as a tool error with a
hint — retrying the same request on the same worker is refused identically, because the gate is the
operator's property of that machine, not a prompt to a model
([ADR-132](../design/decisions/ADR-132-worker-run-policy-gate.md)).

#### Local coding tasks (`code_task`)

With a `code:` section, the reference bundle mounts `code_task` on every worker session. A task
creates a disposable worktree from `base`, lets a full-access local adapter edit it, stages only
the intended changes, runs the gate, and then either returns a diff or pushes one non-forced branch
and opens one pull request. It never merges, never force-pushes and never uses `--admin`; a human
or CI still owns the merge.

```yaml
code:
  repo: /srv/kian/code/kian-runtime
  base: main
  remote: origin
  gate: cargo test --workspace
  target_dir: /srv/kian/code/target
  token_env: GH_TOKEN
  diff_max_bytes: 2097152
  timeout_ms: 1800000
  gate_timeout_ms: 1800000
  max_concurrent: 1
  agent: claude
```

```bash
# run once from cron (every five minutes is the supported cadence); idempotent
kian code reconcile --config /srv/kian/kian.yaml --once --json
```

`code_task {task, agent?, base?, mode?, paths?}` returns either a patch (`mode: "diff"`, capped
at `diff_max_bytes`) or a receipt with the branch, commit, PR number and URL (`mode: "pr"`, the
default). `kian code reconcile` observes each receipt: an open PR is left alone, a merged one is
cleaned up (worktree, local branch, remote branch, then a `--ff-only` pull when the checkout is the
base and clean), and a closed-unmerged or failed task stays as evidence for the operator. Task
semantics are [ADR-129](../design/decisions/ADR-129-local-coding-tasks-worktree-pr-reconcile.md).

## Postgres and multi-replica

sqlite is the default; postgres is the hosted backend. The URL is env-only (the config names the
variable) and postgres mode requires an explicit unique `drain.holder` — both fail closed.

```yaml
storage:
  event_store: postgres
  postgres:
    url_env: KIAN_PG_URL
drain:
  holder: replica-a
```

Multi-replica safety is fencing-based: a claim lands only under conditional admission, LISTEN/NOTIFY
is an advisory wake accelerator, and stale-epoch writes are rejected by the store. The multi-replica e2e runs
two replicas, `kill -9`s the owner and asserts the survivor completes with exactly one end write.
Setup and the replay: [docs/runbook-postgres.md](../docs/runbook-postgres.md).

## Embedded SDK

`kian-sdk` is a wire-only client over the JSON-RPC + SSE contract; it depends on no kian crate and
the surface is frozen additive-only.

```toml
[dependencies]
kian-sdk = { path = "crates/kian-sdk" }
```

```rust
use kian_sdk::KianClient;

let client = KianClient::new("http://127.0.0.1:7433");
let session = client.create_session().await?.session;
client.submit(&session, json!("investigate the CI failure"), None).await?;
client.steer(&session, json!("switch to plan B"), None).await?;   // lands at a safe boundary
client.interrupt(&session).await?;
let state = client.projection(&session).await?;
```

## Harness bridge (dsh)

A harness can keep its interaction model while kian owns durability: the out-of-tree
`kian-ext-dsh` bridge (in the `kian-ext` workspace) drives a `dsh --profile sdk` child over stdio and
maps its events onto existing kian kinds. The kernel compiles in no adapter, so a
`superagent.harness.*` declaration is served by an extension host (the `kian-ext-host` binary or a
comparable host); the in-tree `kian` binary refuses it at assembly ([ADR-122](../design/decisions/ADR-122-harness-bridges-out-of-tree.md)). Config-gated and
default off.

```yaml
superagent:
  harness:
    dsh:
      command: /usr/local/bin/dsh   # or export KIAN_DSH_BIN
      args: ["--profile", "sdk"]
      max_steps: 32
```

#### Live dsh-bridge run log (manual, env-gated)

The live smoke runs only when `KIAN_DSH_BIN` is present; default CI runs against the scripted
contract-v0 fixture peer. The live leg ran green on 2026-11-02 via
[`contrib/dsh-v0-peer/`](https://github.com/flyer103/kian-ext/tree/main/contrib/dsh-v0-peer) in
`kian-ext` against real dsh 0.2.1-rc.5 and real
`deepseek-chat` — full mapped chain, honest `Settled`. Re-run commands and the survey:
[docs/runbook-dsh.md](../docs/runbook-dsh.md).

## Harness bridges (Claude Code / Codex)

The same mount point runs Claude Code (`stream-json`) or Codex (`app-server`) as the worker
template's inner loop; the adapters are out of tree (`kian-ext-claude`, `kian-ext-codex`) and are
contributed by an extension host, so the in-tree `kian` binary refuses these declarations at
assembly ([ADR-122](../design/decisions/ADR-122-harness-bridges-out-of-tree.md)). the harness keeps its tools, sandbox and model, kian keeps the session,
control and audit. Default off; a deployment may declare several harnesses and select one per
worker agent (`superagent.worker.harness` / `superagent.roster[].harness`) — a bridged agent owns
its tools (no `tools:`, no `exec_worker`), and a config with no selection keeps the legacy
single-harness rules ([ADR-049](../design/decisions/ADR-049-per-agent-harness-selection.md)).

```yaml
superagent:
  harness:
    claude:                         # or codex:
      command: /usr/local/bin/claude # or export KIAN_CLAUDE_BIN
      model: claude-sonnet-4-5      # passed to the harness; the harness owns the call
      approvals:                    # the harness's own tool gate, answered by kian
        default: deny
        allow: ["Read", "Bash(*git status*)"]
```

Per-agent harness selection — one Router entry, different worker loops:

```yaml
superagent:
  harness:
    codex:
      command: /usr/local/bin/codex   # or export KIAN_CODEX_BIN
  worker:
    agent: worker
    harness: kian                    # the default worker template's loop
  roster:
    - id: codex-agent
      agent: codex-w                 # an AgentDef with tools: []
      harness: codex                 # this entry's loop
      tools_allow: []
      mandate_template: { scope: codex work, strength: inferred }
      limits: { max_children: 0 }
```

```yaml
superagent:
  harness:
    codex:
      command: /usr/local/bin/codex # or export KIAN_CODEX_BIN
      approval_policy: on-request # `never` refuses boot (it removes the gate)
      # approvals: { default: ask, durable_ask: true }   # ADR-050: durable human gate
      approvals:
        default: deny
        allow: ["commandExecution(*git *)"]
```

The stream records the session's class: a spawned worker's `session/created` carries
`bridge:{name,request_bytes}` ([EVENT-MODEL](../design/EVENT-MODEL.md)), so an audit export states
whether the model request is byte-replayable. Phase-1 limits are the contract's, not a bug: no
`step/request` (no cache/cost audit), no cross-process harness resume (a later input starts a
fresh harness conversation), and `ask` approvals refuse boot until the phase-2 confirmation
design. Start the harness with a gated
approval mode — a bypass flag refuses boot. Contracts, mappings and the capability matrix:
[HARNESS-BRIDGE](../design/HARNESS-BRIDGE.md), [ADR-043](../design/decisions/ADR-043-multi-harness-bridge.md);
live smokes: [docs/runbook-harness.md](../docs/runbook-harness.md).

## Tool permissions (per-call governance)

```yaml
agent:
  tools: ["fs_read", "fs_write"]
  permissions:
    fs_read: allow
    fs_write: deny
```

The decision is evaluated **before** the call is logged and recorded as provenance on `tool/call`
([ADR-015](../design/decisions/ADR-015-tool-permission-provenance.md)); a deny never invokes the tool —
the model receives an honest error result and reacts. Unknown values and keys outside `tools:`
refuse to start. Absent table = empty = allow-all, byte-identical to a server without the feature.

`ask` defers instead of deciding:

```yaml
agent:
  tools: ["send_email", "read_issue"]
  permissions:
    send_email: ask
confirmation:
  ttl_ms: 86400000        # absent/0 = answer whenever
```

The session goes `idle` with end reason `awaiting_input`; `kian pending <uuid>` lists the call and
`kian confirm <uuid> <call-id> --approve|--reject` answers it (or the `confirm`/`pending` RPCs).
Approving invokes the frozen call and appends its result; rejecting appends the honest error.
Contract: [CONFIRMATION-MODEL](../design/CONFIRMATION-MODEL.md)
([ADR-036](../design/decisions/ADR-036-durable-confirmation-plane.md)). `ask` works on plain
sessions and, since phase 2, on worker agents: a waiting worker ends `awaiting_input` without a
completion report and keeps its thread, so the answer resumes the same session (resident Router
agents still refuse `ask`).

A decision can also arrive **through a channel** — the point of this for a phone-side setup is that
the reply never reaches the model:

```yaml
superagent:
  confirm_answers:
    channels: [phone]        # absent or empty = off; one channel per line
```

with a channel that is declared in `superagent.channels` and whose `type` is `mock-im`, or a
channel of an extension type whose host declares it answer-capable (in tree the boot refuses
anything else, and it refuses a channel that is admitted as `class: ignore`). The owner then answers a pending call with a message the intercept consumes:

```
approve q7k2mf
reject  q7k2mf   the target path is wrong
```

- the six-character code is derived from `(session, tool/call seq, call id)` — it is a correlation
  token, not a secret. The authority is the **sender handle**: the channel allowlist already
  refused every other sender before the event existed, so a leaked code approves nothing;
- a well-formed code that names no pending call is dropped and audited (`reason=answer_no_match`),
  never forwarded as a task; a message that merely *starts* with a verb — or whose second word is
  not a code (`同意，但先把 X 改一下`, `approve abc123`) — is ordinary input, because dropping a
  person's words would lose real work and free text is never a decision; the Router is told to
  treat "it's approved" as a request to check, never as an assertion;
- the write goes through the same `confirm` seam the CLI/RPC use (`control/confirm` plus the
  `tool/result.confirmation` stamp), so TTL expiry, `not_pending` and archived-session outcomes are
  identical;
- with the key set, the Router additionally gets a read-only `pending_decisions` tool (it lists the
  open calls with their codes) and a frozen prompt line: never assert a confirmation happened, treat
  free text as a request to check. The reply's own transport is still the only place the text could
  be recorded — the command is not persisted, by design.

Contract: [CONFIRMATION-MODEL §14d](../design/CONFIRMATION-MODEL.md#14d-phase-3a--channel-answers-closed-vocabulary-landed)
and [ADR-051](../design/decisions/ADR-051-channel-answers.md).

## Hook plugins (`sidecars:`)

Operator-trusted sidecar processes subscribe to harness hooks over a stdio JSON-lines ABI
([PLUGIN-SPEC](../design/PLUGIN-SPEC.md)): `tool/pre` can deny a side effect before it happens — a ReAct tool or a harness-gated Claude
Code/Codex tool alike (the honest error says which plugin and why) — and every port is
observable. Deadlines, digest-pinned
spawns, quarantine and fail-closed defaults are the contract's own. Any language works — the
reference approval gate is a small Python stdlib script:

```yaml
sidecars:
  plugins:
    approval-gate:
      manifest: "/etc/kian/plugins/approval-gate.toml"
  scopes:
    server: ["approval-gate"]   # every session
```

Absent the `sidecars:` section, behavior is byte-identical — no bus, no spawns.

## Agent memory (notes + dreaming)

Memory is a bundle over the same event stream: a memory session whose drain ("dreaming") reads a
bounded range of a source session's transcript and appends `memory/note` events — immutable claims
keyed by subject, carrying provenance (`derived_from`) and a fail-closed
`candidate|verified|stale` status. Notes are non-context events: no session's model request bytes
change. Absent the `memory:` section, behavior is byte-identical (memory off).

```yaml
memory:
  scope: my-agent            # the agent identity whose memory this is
  session: 0f9c2a11-…        # the memory-session chain anchor: new sessions open with the
                             # latest segment's verified notes (absent = injection off)
  inject:
    max_items: 20            # default; over-cap renders subject + one-line excerpt only
    max_bytes: 4096          # default; the rendered index never exceeds this
  dreamer:
    agent: my-agent          # a named agents: entry or the default agent: id
    max_bytes_read: 262144   # default 256 KiB; an over-budget dream is refused, not truncated
    max_notes: 20            # default; an over-cap answer is refused, not truncated
```

With the server running (`memory dream` goes through the `memory_dream` ops method).
`memory.session` stays the chain anchor; a dream settles its memory session, so each
recurring round first opens the active head with `memory rotate` (it returns a non-terminal
head unchanged, or creates one deterministic successor when the tail is terminal):

```bash
ANCHOR=$(target/debug/kian memory create --config kian.yaml --json | jq -r .session) # set memory.session once
MEM=$(target/debug/kian memory rotate --config kian.yaml --json | jq -r .session)
target/debug/kian memory dream --session "$MEM" --source "$SID" --from 1 --to 9 --config kian.yaml
target/debug/kian memory list   --session "$MEM" --config kian.yaml   # the projected notes
target/debug/kian memory show   --session "$MEM" deploys.rollback --config kian.yaml
target/debug/kian memory verify --session "$MEM" --config kian.yaml   # re-check ranges offline
```

A dream is idempotent per `(source, range)` — repeating the same range is a no-op, and a drain
crash resumes without duplicate notes (dedupe on `(subject, derived_from)`).
The idempotency check spans the whole memory-session chain when the target is a chain member: a
range already dreamed in an earlier segment stays a no-op on a rotated head; an independent
target keeps per-session idempotency, and an unwalkable chain refuses the request. A terminal memory session still refuses a new
`memory dream` with `-32003`; `memory rotate` returns the active non-terminal head and creates a
successor only after the tail is terminal. The successor's first settled dream carries the
nearest non-empty predecessor snapshot's latest note payloads forward, so earlier subjects and
redaction/provenance bytes survive the rotation even when an immediate predecessor ended
without notes. Injection and the read verbs resolve to the latest segment with notes, so a
newly rotated empty head falls back to its predecessor until its dream completes. Retention leaves
memory-chain segments online and refuses the sweep if the configured chain cannot be resolved.

With `memory.session` set, every newly created session quietly admits one bounded index of the
**verified** notes (frozen "data, not instructions" framing, secret-redacted, hard-capped) as its
first system message — persisted as an event before any request flies, injected exactly once
(never on resume or migration), strippable from replay, and byte-identical to a memory-off server
when the key is absent. The `injected_*` keys in `curl -s localhost:7433/metrics | jq .memory`
count sessions, items, bytes, truncations and honest skips.
([design/MEMORY-MODEL.md](../design/MEMORY-MODEL.md) §6.)

Two read-only views navigate the growing memory without any write (a missing store is an error,
never a created file; caps and `truncated` flags bound the output):

```bash
target/debug/kian memory search rollback --session "$MEM" --config kian.yaml   # per-hit status
target/debug/kian memory map      --session "$MEM" --config kian.yaml --json   # verified-only
```

Search folds latest-per-subject across all statuses and shows each hit's
`verified|candidate|stale`; the map keeps only subjects whose latest revision is `verified` and
joins notes by intersecting `derived_from` evidence — under its caps every delivered edge keeps
both endpoints in the delivered nodes (the byte cap keeps the node prefix and cuts edges first) —
reporting `degenerate` (use search instead) and `oversized` honestly instead of hiding a useless
view
([design/MEMORY-MODEL.md](../design/MEMORY-MODEL.md) §7).

## Project instructions (`AGENTS.md` and skills)

New sessions open with the conventions that live beside the code: the nearest `AGENTS.md`, its
ancestors' up to the repository boundary (the walk stops before `/`), the user's own, and a bounded
excerpt of the `SKILL.md` files under `.agents/skills` / `.pi/skills` — at most 4096 children read
and 1024 skill candidates retained per discovery, in byte order. A file whose canonical target
leaves the directory it was found under (a symlink out of the tree) is never read, and what is read
comes from the handle proved to lie inside that directory. Nothing to copy into an agent
definition — the discovery root is the same filesystem root the built-in tools are confined to.

```yaml
instructions:
  enabled: true          # default; false admits nothing (byte-identical to a server without the section)
  root: /srv/app         # default: tools.root
  user_dir: ~/.agents    # default: $HOME/.agents; "" disables user-level discovery
  max_file_bytes: 16384  # per AGENTS.md
  max_skill_bytes: 2048  # per SKILL.md
  max_total_bytes: 32768 # sum of the injected content
```

Every injected file is attributed by path, secret-redacted and capped; a cut is marked inline and
the trailer names up to 16 withheld paths per list followed by how many more there were (the marker
carries the exact counts), so the model always knows what it did not see. The block enters as the
session's first system message, ahead of the memory
index, and never on resume, takeover or migration.

Semantics: [ADR-137](../design/decisions/ADR-137-native-project-instructions-injection.md) ·
the event key: [EVENT-MODEL](../design/EVENT-MODEL.md) §4.2.

## Read model (versions, snapshots, views, retention)

Every serving read is versioned and disposable — the event stream stays the only truth.
`projection` answers unchanged reads with one version check; SSE frames carry `id: <seq>` and
reconnect with `Last-Event-ID`; recovery loads the latest verified snapshot and replays only the
tail. Snapshots and views default on (`read_model:`) and can be disabled for byte-identical
full-derivation behavior.

Retention is opt-in and export-only (default off): terminal sessions leave the online store only
behind a verified package that reproduces the audit export byte-identically; reads of an archived
session answer the explicit `archived` error with import guidance.

```bash
# unchanged poll ($V = the version you last saw): one version check, no state in the answer
NO_PROXY=127.0.0.1,localhost curl -s localhost:7433/rpc -H 'content-type: application/json' \
  -d '{"jsonrpc":"2.0","id":1,"method":"projection","params":{"session":"'"$SID"'","since":'"$V"'}}'
# → {"jsonrpc":"2.0","id":1,"result":{"version":9,"unchanged":true}}

# opt-in retention (fail-closed: archive_dir + one threshold required when enabled)
# retention:
#   enabled: true
#   archive_dir: /var/lib/kian/archive
#   min_age_ms: 2592000000        # terminal ≥ 30 days
target/debug/kian archive run    --config kian.yaml          # verify → marker → delete, idempotent
target/debug/kian archive verify <uuid> --config kian.yaml   # re-check hashes + replay offline
target/debug/kian archive receipts --config kian.yaml        # rebuild the channel replay ledger
```

## Scheduled turns (`superagent.cron`)

```yaml
superagent:
  cron:
    schedules:
      - id: night-audit
        expr: "30 3 * * 1-5"          # or an @alias: @daily, @weekly, ...
        tz: Europe/Berlin
        target: { channel: lark, topic: ops }   # extension-contributed (ADR-101)
        prompt: "audit the repo and summarise drift"
        worktree: true                # detached per-firing git tree
    harness:                          # optional; default is `dsh --profile headless "<prompt>"`
      raw: true                       # any harness: argv = args + "<prompt>" (no --profile)
      command: /usr/local/bin/claude
      args: ["--print", "--output-format", "text"]
```

Every due slot is claimed once in `cron_firings` and runs as an ordinary turn — on the resident
engine, or in a detached worktree when `worktree:` is declared (disk guards and
`keep_on_failure` apply). Inspect and drive it from the CLI (the `kian-ext-host` binary of the `kian-ext`
checkout):

```bash
kian-ext-host cron list   --config kian.yaml            # declarations, next fire, last outcome
kian-ext-host cron logs   --schedule night-audit --limit 20
kian-ext-host cron run-now night-audit --config kian.yaml   # one explicit slot
kian-ext-host cron rm     night-audit --config kian.yaml    # drop the store row
```

Semantics: [design/CRON-MODEL.md](../design/CRON-MODEL.md); decision:
[ADR-034](../design/decisions/ADR-034-cron-scheduler.md).

## Declarative jobs (`superagent.jobs`)

A job is a *plan* of steps, not one prompt: each step declares the capabilities it needs (`requires`) —
never a hostname — what it produces, and how it is proven done. A trigger starts a run; the run is
an ordinary session whose driver dispatches one child session per step and parks between ticks.
Delivery is its own conductor action, so the words that land are the ones the channel's receipt
names.

```yaml
superagent:
  jobs:
    jobs:
      - id: digest
        limits: {deadline_ms: 900000}
        plan:
          - id: gather
            requires: [net.unrestricted]        # a hostname is never a selector
            prompt: "Collect today's sources; at most 40 lines."
            produces: {name: sources, media: text, max_bytes: 24576}
            timeout_ms: 120000
            retries: 1
            verify:
              - {check: final_message_present}
              - {check: min_tool_results, n: 1}
          - id: compose
            depends_on: [gather]
            inputs: [{step: gather, name: sources}]
            prompt: "You are the editor. Use the supplied sources; do not fetch."
            produces: {name: digest, media: text, max_bytes: 24576}
            verify: [{check: final_message_present}]
          - id: send
            action: deliver
            depends_on: [compose]
            channel: imessage
            target: {handle: "+8613800000000"}
            content: {from_artifact: {step: compose, name: digest}}
            verify:
              - {check: delivery_receipt, channel: imessage, target: {handle: "+8613800000000"}}
    triggers:
      - id: digest-morning                      # the schedule id; defaults to the job id
        job: digest
        expr: "0 9 * * *"
        tz: Asia/Shanghai
        catch_up: latest                        # skip | latest
    alerts:
      - id: digest-failed
        on_failure_of: digest
        channel: lark                           # must differ from every deliver channel
        target: {topic: ops}
```

The alert channel must differ from every deliver channel of the job (a failure of the delivery path
cannot be reported through itself): a single-channel deployment needs a second channel before it can
alert on that channel's own failures.`

Inspect and drive runs from the CLI (the `kian-ext-host` binary of the `kian-ext`
checkout):

```bash
kian-ext-host job list   --config kian.yaml             # jobs, plan digests, triggers, alerts
kian-ext-host job status digest@2026-11-23T01:00:00Z    # one run: steps, attempts, workers, outcomes
kian-ext-host job status digest                         # one job: header + recent firings
kian-ext-host job run    digest --config kian.yaml      # a manual slot (never deduped with a cron slot)
kian-ext-host job cancel digest@manual:01JBQ4Z7Q9K3YV6N8M2X0T5R4E
```

`kian-ext-host job status --json` emits the projection fields defined by [JOB-MODEL §15](../design/JOB-MODEL.md#15-status-and-the-cli):
run `status`, `reason`, `plan_source`, `plan_author` and `status_basis`, plus each step's
`next_due_ms` and the settled attempt's `gate` and `checks`. Legacy A1 rows omit the provenance
fields instead of fabricating them; `status_basis: "stream_only"` marks a read without the runtime
liveness input.

What the contract guarantees: a run's plan is frozen at admit, so editing `jobs:` never changes a
run in flight; a retry is a new attempt on a fresh child (never a rebind); an unwritable effect is
refused rather than repeated; a step that is not proven done makes the run `unverified`, never
`succeeded`; and a run's outcome is written before the run ends, so the settlement sweep, the alert
and `kian-ext-host job status` all read the same fact.

### Structured output

An agent step may declare `output_schema`; admission adds the parameterless
`report_matches_schema` check after the default checks. The schema uses the roster's closed
vocabulary and is bounded to 8 KiB of canonical JSON. An empty final message, text that is not one
JSON value, or a value that misses the schema settles the attempt `invalid_output` with no
artifact; a valid value is stored byte-for-byte as the step's result artifact.

```yaml
          - id: triage
            action: agent
            prompt: |
              Reply with one JSON object: {"decision": "accept" | "reject", "reason": string}.
            output_schema:
              type: object
              required: [decision, reason]
              properties:
                decision: {type: string, enum: [accept, reject]}
                reason: {type: string, minLength: 1}
              additionalProperties: false
```

### Timeouts, cancellation and one-shot resume

A step's `timeout_ms` is enforced by the parent: the conductor settles the attempt `timed_out`,
writes a terminal child-cancel intent into the child's inbox and never appends to the child stream.
`kian-ext-host job cancel <run>` does the same for every outstanding child and commits exactly one
`cancelled` run verdict after the intents. A write whose external effect is unknown settles
`needs_operator` and leaves the run interrupted with no verdict; once the operator has verified
that the effect did not happen, one explicit assumption authorizes one continuation.

```bash
kian-ext-host job cancel digest@manual:01JBQ4Z7Q9K3YV6N8M2X0T5R4E
kian-ext-host job resume digest@manual:01JBQ4Z7Q9K3YV6N8M2X0T5R4E \
  --step compose --assume-no-effect --reason "verified no write reached the remote" \
  --config kian.yaml
```

### Reading a run over the wire

The committed-prefix status read is also served over HTTP, JSON-RPC and SSE. The stream sends
exactly one `status` frame, then `done`; an unknown run is `-32009`, an archived run
`-32007`, a malformed run id `-32602`, and a malformed stored marker `-32000`.

```bash
target/debug/kian serve --config kian.yaml
curl -s  http://127.0.0.1:7400/jobs/digest@manual:01JBQ4Z7Q9K3YV6N8M2X0T5R4E
curl -sN http://127.0.0.1:7400/jobs/digest@manual:01JBQ4Z7Q9K3YV6N8M2X0T5R4E/events
```

The same envelope is the JSON-RPC result of `job_status` with `{"run": "<job>@<slot>"}`.

### Inline plans

A run can be admitted from a local document instead of `superagent.jobs`: the file supplies exactly
`{id, limits, steps}`, its `id` must equal the requested job id, and provenance records
`inline`/`operator`. Inline and config plans go through the same admission primitive (validation,
secret scan, canonical digest, identity-conflict check, inbox admission).

```bash
kian-ext-host job run digest --plan ./digest-plan.yaml --config kian.yaml
```

### Binary artifacts

A binary artifact is a disposable blob cache entry referenced by a content-addressed id in the
event stream. The producer must be an agent step declaring a frozen receipt selector: exactly one
successful child-side tool call/result pair carrying
`{"name": <artifact>, "artifact": {"id", "size", "media_type"}}`. A missing, ambiguous or
mismatched receipt is `artifact_unavailable`; a vanished blob is never empty bytes and never
success. Binary artifacts feed `deliver` steps only, not agent prompts.

```yaml
          - id: render
            action: agent
            requires: [media.render]
            prompt: "Render the chart with the chart tool; reply with its receipt."
            produces:
              name: chart
              media: binary
              max_bytes: 8388608
              selector: { tool: chart_render, artifact_name: chart }
          - id: send-chart
            action: deliver
            depends_on: [render]
            channel: lark
            target: { topic: ops }
            content: { from_artifact: { step: render, name: chart } }
```

The target adapter must declare media support; a non-capable adapter is refused before any intent
or send is written.

### Parent and event triggers

Besides cron, a trigger may observe a committed source-run verdict (`parent`) or a channel/session
event (`event`). Both resolve a canonical occurrence identity before admission, so observing the
same occurrence twice converges on the same `(job, slot)`, and an ancestry cycle admits no run.

```yaml
    triggers:
      - id: digest-after-source
        job: digest
        kind: parent
        parent:
          job: source-digest
          outcomes: [succeeded, failed]
      - id: digest-after-github
        job: digest
        kind: event
        event:
          source: channel
          channel: github
          match: { topic: main }
      - id: digest-after-session
        job: digest
        kind: event
        event:
          source: session
          session: 3f2c9e7b-6a4d-4c1e-9b2a-0d5f8e7c1a2b
          kinds: [assistant/message, session/ended]
```

A channel trigger observes events after the admission-class and hook decisions, and a session
trigger tails committed durable events; neither owns a schedule or a second scheduler.

### Parallel fan-out and cross-run gates

`max_parallel` accepts 1..=32 (default 1). Only read-only agent attempts overlap; every write agent
attempt and every deliver attempt is an exclusive work slot, and a committed reservation, a live
child and an outstanding delivery intent each occupy one slot once.

```yaml
        limits: { deadline_ms: 900000, max_parallel: 4 }
```

`depends_on_runs` gates a step on one exact upstream `(job, slot, step)`; there is no latest-run,
version or wildcard lookup. It is a readiness gate only: no artifact, budget or cancellation crosses
the edge. The consumer waits at most `defer_budget_ms`, then settles failed with a
`dependency_failed` check naming the reason; `accept_unverified: true` additionally lets an
unverified target run and step satisfy the edge.

```yaml
          - id: publish-digest
            action: agent
            depends_on_runs:
              - job: source-digest
                slot: manual:01JBQ4Z7Q9K3YV6N8M2X0T5R4E
                step: publish
            prompt: "Publish the digest now that the upstream publish is proven."
```

Semantics: [design/JOB-MODEL.md](../design/JOB-MODEL.md); decision:
[ADR-052](../design/decisions/ADR-052-job-model.md).

## Self-dev proposals (propose, review)

A self-dev run turns one verified evidence pack into a reviewable patch proposal. It is an
ordinary job run: the pack is frozen into the run's `job.selfdev` key at admit, the patch is a
step artifact, and a successful run means only that a patch exists inside the declared surface —
not that it was merged.

Produce the pack, then trigger the run:

```bash
kian-ext-host self evidence --session <uuid> --seq <n> --out evidence/incident --config kian.yaml
kian-ext-host job run self-dev --pack evidence/incident --config kian.yaml --json
```

`--pack` verifies the package before anything is written (each file's sha256, the per-file digest
fold and the manifest), then admits one manual slot. A pack that does not verify exits 2 with
`evidence pack does not verify: <reason>` and leaves no run row. `--base <commit>` overrides the
base commit recorded in `repo.json`; `--force` overrides the breaker below.

The plan declares the denial surface, and it is frozen with the plan digest, so a run cannot
widen it:

```yaml
superagent:
  jobs:
    jobs:
      - id: self-dev
        limits: { deadline_ms: 3600000, max_parallel: 1, consecutive_failures: 3 }
        plan:
          - id: patch
            action: agent
            requires: [repo.kian]
            prompt: |
              Read the evidence pack and the repository, then reply with a unified diff.
              The diff is the proposal; no prose after it.
            produces: { name: patch, media: text, max_bytes: 262144 }
            verify:
              - check: artifact_within_cap
                name: patch
              - check: patch_paths_allowed
                artifact: patch
                allow: ["crates/**", "docs/**", "design/**", "README.md"]
                deny: ["design/decisions/**", "kian.yaml", "scripts/**", "AGENTS.md"]
          - id: deliver
            action: deliver
            depends_on: [patch]
            optional: true
            on_failure: continue
            channel: imessage
            target: { handle: "+8613800000000" }
            content:
              text: |
                A self-dev proposal is ready in the kian stream; read it with kian-ext-host job status.
            verify:
              - check: delivery_receipt
                channel: imessage
                target: { handle: "+8613800000000" }
```

`patch_paths_allowed` parses the diff the step produced: every path must be repository-relative
(`..` segments, absolute paths and escapes out of the root fail), match at least one `allow` glob,
match no `deny` glob (deny wins), and at least one path must be a non-test path. An unparsable
diff, a patch that only touches tests, or a path outside the declared surface fails the check with
the offending paths named, and the artifact stays on the stream for a human to read.

The breaker refuses a run when the last `consecutive_failures` run verdicts of the job are all
`failed`: nothing is written and the command exits 2 with `selfdev_circuit_open`. `--force` admits
once and records `circuit_overridden: true` inside `job.selfdev`.

Publishing is a tool call, not a job action. A plan that publishes adds one agent step whose
evidence is `publish_ok` (JOB-MODEL V33): the step consumes exactly one input, the patch artifact,
and calls the tool once with no arguments, and the tool derives the run, the step, the base commit,
the branch, the worktree and the patch bytes from the committed streams. Add it after `patch`:

```yaml
          - id: publish
            action: agent
            depends_on: [patch]
            inputs: [{ step: patch, name: patch }]
            prompt: |
              Call the publish tool exactly once, with no arguments. If it refuses, report the
              refusal verbatim; do not work around it.
            timeout_ms: 3900000
            retries: 0
            effect: write
            verify:
              - check: publish_ok
```

The step names no capability and no credential: the deployment mounts the tool, and the operator's
`selfdev.publish` block is the only authority over where a publish writes. A new plan still cannot
declare `action: publish` (JOB-MODEL V32); that shape exists only to replay a plan frozen before
the tool landed ([ADR-084](../design/decisions/ADR-084-publishing-is-a-tool-not-a-job-action.md)).

The operator configuration is the whole authority surface: `gates` decides whether the scoped gate
must pass, `push` and `pull_request` decide whether the tool may write to the remote, and the
credential is read from the named environment variable only when a push is requested.

```yaml
selfdev:
  publish:
    repo: /Users/you/src/kian        # the checkout the derived worktree is built from
    remote: origin                   # the remote the branch is pushed to once
    base: main                       # the branch the pull request targets
    gate: ./scripts/selfcheck.sh     # the one command that judges the proposal
    gates: true                      # run the gate; refuse the publish when it fails
    push: false                      # S2a: local commit only
    pull_request: false              # requires push; opens one PR with the audit chain
    token_env: KIAN_PUBLISH_TOKEN    # read at publish time, never written down
    author: { name: kian-bot, email: kian-bot@example.com }
    target_dir: /Users/you/.cache/kian-publish-target   # optional: CARGO_TARGET_DIR for the gate
```

`push: true` requires `token_env`; `pull_request: true` requires `push: true`. `gh` must be on
`PATH` and authenticated for a pull request. The token is exported only into the `git push` and
`gh pr create` child processes — every other child runs with the variable removed — and never
reaches an event, a log or a plan argument.

For the tool path the sequence is the same as the frozen conductor's, with the tool doing the
writing: it re-reads the patch artifact from the producer's stream and re-verifies its digest,
derives `branch = selfdev/<run_session>` and
`worktree = <repo>/.agents/worktrees/selfdev-<run_session>`, creates the worktree at the frozen
base commit, applies the patch, commits it with `Kian-Run` / `Kian-Plan-Digest` /
`Kian-Patch-Sha256` / `Kian-Pack` trailers, and runs the gate inside the worktree. With
`push: true` it pushes the branch once, never forced; with `pull_request: true` it opens one pull
request whose body carries the audit chain, and the receipt records `push {remote, ref}` and
`pull_request {base, head, url}`. A publish is never retried (`retries: 0`): a worktree that
already exists, or an attempt whose receipt was never written, settles `needs_operator` and leaves
the worktree for a human; a patch that does not apply fails the step with git's own stderr; a gate
that exits non-zero fails the step with its exit code in the receipt and nothing is pushed.
The child stream's receipt carries the branch, the commit, the gate's exit code, `push` and the
pull request URL; the step's `publish_ok` check judges it, `kian-ext-host job status` shows that verdict, and
`kian-ext-host self verify` recomputes the chain from the same receipt. A plan frozen before the tool landed
still replays the conductor copy, and `kian-ext-host self verify` reads whichever receipt its run produced.

The gate inherits `CARGO_TARGET_DIR` from `target_dir`; point it at a directory no other working tree
builds into, or each tree's build replaces the other's artifacts. A branch already on the remote
refuses the push instead of being overwritten, and a push that landed while the pull request failed
settles `needs_operator` with the branch on the remote: open the pull request by hand or delete the
branch.

The chain survives the merge, and `kian-ext-host self verify` checks it without writing or fetching:

```bash
kian-ext-host self verify self-dev@manual --config kian.yaml
kian-ext-host self verify self-dev@manual --merged --base main --json
```

It recomputes the frozen plan digest, the artifact bytes through their producer ref, the publish
receipt, the commit's parent, diff and `Kian-*` trailers, and the branch; `--merged` also requires
the commit to be an ancestor of the base. Each link prints one line on success, and the first broken
link exits 2 as `audit chain broken at <link>: <detail>`. It reads local git only — fetch a branch
that exists only on the remote before verifying — and reports a squash or rebase merge as
`not merged into <base>`, because the artifact commit is no longer in history. Merge with a merge
commit ([ADR-075](../design/decisions/ADR-075-landing-is-the-owners-merge-verified.md)).

`succeeded` means a proposal exists. It does not mean the bug is fixed, that the patch applies to
a newer `main`, or that anyone reviewed it — landing stays with the owner.

Semantics: [design/SELF-EVOLUTION-MODEL.md](../design/SELF-EVOLUTION-MODEL.md); decisions:
[ADR-069](../design/decisions/ADR-069-self-evolution-is-a-proposal-pipeline.md),
[ADR-071](../design/decisions/ADR-071-publish-is-a-conductor-action.md) (superseded for new plans),
[ADR-075](../design/decisions/ADR-075-landing-is-the-owners-merge-verified.md),
[ADR-084](../design/decisions/ADR-084-publishing-is-a-tool-not-a-job-action.md),
[ADR-085](../design/decisions/ADR-085-the-publish-tool.md).

## Model profiles

`model_profiles:` declares what a provider/model pair can do. A slot with no profile keeps the
frozen V1 request body byte-for-byte; a declared profile builds the V2 body, carrying only the
declared `thinking`, `effort` and `max_output` fields and deciding whether reasoning is replayed.

```yaml
model_profiles:
  deepseek/deepseek-flash:
    dialect: openai_chat
    context_window: 1000000
    max_output: 384000
    reasoning: true
    thinking: true       # explicit toggle; absent leaves the provider default
    effort: high         # low | high | max; requires reasoning: true
    vision: true
    strict: true
    cache: true
```

The profile is part of the session's slot binding: changing it for a live session requires a
`slot/migration`, never a silent request-shape change. Semantics:
[ADR-054](../design/decisions/ADR-054-request-plans-and-model-profiles.md).

An endpoint also takes an optional size bound, so a request the carrier would drop fails honestly
before any byte flies:

```yaml
providers:
  vadis:
    base_url: http://127.0.0.1:8290/v1
    api_key_env: VADIS_API_KEY
    max_request_bytes: 33554432   # match the carrier's inbound bound
```

`providers.<name>.max_request_bytes` (bytes, floor 1024, absent = off) is checked against the
serialized body; over it the turn fails `request_too_large` naming both sizes with nothing sent, and
an HTTP 413 from the upstream classifies the same way. The class is non-retryable by default — the
same bytes cannot succeed. A deployment that wants compaction to shrink the history first opts in:

```yaml
recovery:
  rules: # an explicit table replaces the defaults, so keep the rules this deployment relies on
    - class: rate_limited
      action: { backoff_retry: { delay_ms: 500 } }
    - class: empty_response
      action: { backoff_retry: { delay_ms: 250 } }
    - class: context_overflow
      action: compress_then_retry
    - class: provider_down
      action: failover
    - class: tool_failed
      action: interrupt_ask
    - class: request_too_large
      action: compress_then_retry # fold once, then retry the smaller request
```

The refusal then folds the old turns into a summary — one ordinary maintenance turn, the most
recent turns kept verbatim, at most twice per drain episode — and the retry carries the smaller
request. This arm answers a refusal the pre-flight cannot predict: a carrier limit below the
declared bound, no declared bound at all, or a fallback target building its own body; with a bound
declared the pre-flight usually folds first and this path is the backstop. When no fold can
reclaim anything the turn settles failed as before. The classes left out
above (`store_failure`, `budget_exhausted`, `validation_failed`, `unknown`) carry a `fail` rule in
the default table; omitting them here matches it, because a class with no rule runs no recovery
action and the turn settles failed. Semantics:
[ADR-068](../design/decisions/ADR-068-oversized-request-classification.md) and
[ADR-074](../design/decisions/ADR-074-oversized-request-folds-under-policy.md).

With the bound declared, it also decides *when* the loop folds: the rendered request (artifact bytes
inlined, tool schemas sorted, plan body serialized) is measured before the turn exists, and a body
over the bound makes the loop fold old turns instead of persisting and sending an oversized one.
Read the bound as a retention knob — history older than `keep_recent_turns` is summarized earlier
than the context window alone would require. Semantics:
[ADR-072](../design/decisions/ADR-072-request-byte-pressure-folds-history.md).

## Session budgets

`agents.<name>.budgets.tokens` is a real ceiling: the loop builds the request plan, projects
`base + Σbudget/raised − Σturn/end.usage`, and refuses the turn when the worst case
(`estimate.high + max_output`) would exceed it — no request is sent and no `step/request` is
written. The session ends `awaiting_budget` (`running → idle`, resumable); a raise resumes it.

```yaml
agents:
  worker:
    id: worker
    budgets: { tokens: 5000000, wall_clock_ms: 3600000 }
    model_slots:
      main: { provider: deepseek, model: deepseek-flash }
    tools: ["fs_list", "fs_read", "fs_write", "exec"]
```

A configured budget is pinned on `session/created` (replay never depends on today's config); a
session with no budget keeps the legacy stream. Raise a parked (or running) session:

```bash
target/debug/kian raise-budget <uuid> --tokens 2000000 --reason "extend the audit"
target/debug/kian raise-budget <uuid> --tokens 2000000 --idempotency-key topup-1 --json
curl -s localhost:7433/rpc -H 'content-type: application/json' -d \
  '{"jsonrpc":"2.0","id":1,"method":"raise_budget","params":{"session":"<uuid>","tokens":2000000}}'
```

Outcomes: `accepted` (durable row, the drain resumes), `deduplicated` (identical raise already
admitted), `terminal` (session completed/cancelled/rotated — nothing admitted). Both amounts absent
or zero is refused. `wall_clock_ms` is recorded and projected but not enforced while a drain is
idle. Semantics: [ADR-055](../design/decisions/ADR-055-session-budget-gate.md).

## Off-peak deferral

A batch submission or a scheduled firing can be allowed to wait for an off-peak pricing window.
Deferral is opt-in only and never applies to interactive work: a CLI run, a chat message, a channel
message or a steer always runs immediately.

`@yaml
pricing:
  peak_windows:
    - weekdays: [mon, tue, wed, thu, fri]
      start: "01:00"
      end: "04:00"
      timezone: UTC
defer:
  sweep_interval_ms: 5000     # due-wake scan cadence; correctness never depends on it
  max_wait_ms: 43200000       # 12 h: beyond this the admission runs now, with a reason
`@

The planner reads the same price book the cost projection uses (peak windows plus the
`pricing.holidays` calendar), so "off peak" means the same thing everywhere. The `defer:`
section requires `pricing.peak_windows` to declare at least one off-peak minute in a week — an
always-peak calendar refuses boot instead of deferring forever, and a schedule that declares
`defer: off_peak` without a `defer:` section refuses load.

JSON-RPC `submit`/`queue` accept the optional `defer` parameter:

`@bash
curl -s localhost:7433/rpc -H 'content-type: application/json' -d \
  '{"jsonrpc":"2.0","id":1,"method":"submit","params":{"session":"<uuid>","content":"nightly audit","defer":"off_peak"}}'
# {"deduplicated":false,"deferred":true,"eligible_at_ms":1795000000000}
`@

A cron resident schedule declares the same policy (a worktree schedule cannot defer — it is an
isolated external job with no inbox row):

`@yaml
superagent:
  cron:
    schedules:
      - id: night-audit
        expr: "30 3 * * 1-5"
        target: { channel: cron-jobs, topic: audit }
        prompt: "Audit .state/ for orphaned worktrees."
        defer: off_peak
`@

The deferred row is an ordinary inbox row with a future `eligible_at`: it is persisted before any
wake (admit-before-wake), invisible to the drain until due, and `kian serve` wakes it with a
due-wake sweep. `eligible_at` is a not-before gate, not a promise of when the turn runs — a later
drain may still be busy. When the next off peak is farther than `defer.max_wait_ms`, or the admit
instant is already off peak, the admission runs immediately and records the reason
(`deferred: false`). Without a `defer:` section, a request carrying `defer` is refused with
`-32602` rather than silently running now. Semantics:
[ADR-060](../design/decisions/ADR-060-off-peak-deferral.md).

## Context compaction

When the bound model profile declares a `context_window`, the loop keeps a long session inside it
by folding old turns behind one summary instead of dying at the limit. Folding is the only action
that invalidates the provider prefix cache, so it is triggered by evidence only: the next request's
worst case (projected context plus the declared `max_output`) reaching 90% of the window, the
provider itself answering a context-overflow error, or — only when the recovery table resolves the
class to `compress_then_retry` — the provider refusing the request as too large
([ADR-074](../design/decisions/ADR-074-oversized-request-folds-under-policy.md)). Nothing is
compacted for cost, and a session whose profile declares no window never folds preventively; a byte
refusal with no policy opt-in still fails the turn.

```yaml
model_profiles:
  deepseek/deepseek-flash:
    dialect: openai_chat
    context_window: 1000000
    max_output: 384000
    reasoning: true
```

The fold is itself a persisted maintenance turn: a `turn/start`, a `step/request` carrying
`purpose: "compact"`, the summarizer request body, and - only after the summary exists - the
`compact` event. A failed summarizer leaves the context untouched (the failed request is still
persisted and priced). Defaults keep the four most recent turns verbatim, require at least 1024
reclaimed tokens per fold, fold only under the 90% pressure gate, and allow at most two folds per
drain episode; an embedder driving the loop directly can override them with
`ReActLoop::with_compaction`. Ordinary turns reserve ten percent of the session token budget for
maintenance requests, so a session can always pay for the compaction that prevents the overflow.

Both operator views follow the purpose: `kian cache-stats` pairs only ordinary requests (a
maintenance body is never reported as an unexpected prefix change), and `kian cost` prints
maintenance requests and their subtotal apart from turns. Semantics:
[ADR-058](../design/decisions/ADR-058-production-compaction-and-maintenance-reserve.md).

The cost axiom is checkable rather than asserted: [scripts/cache-evidence.sh](../scripts/cache-evidence.sh)
drives three ordinary turns through a mock provider, kill -9's the server mid-turn, restarts it on
the same sqlite, and prints the persisted request-prefix hashes plus `kian cache-stats`. The
[runbook](../docs/runbook-cache.md) records the expected output and what the proxy does not prove
(no provider-side hit rate).

## Tool result artifacts

A large tool result (a fetch, an OCR page, an `exec` dump) does not belong in the log or in the
model's context in full. With an `artifacts:` block configured, the engine rewrites any successful
`tool/result` above `inline_max_bytes` into a content-addressed reference plus a bounded preview
**before** appending it — so the persisted bytes are exactly what the model sees, and replay works
with or without the blob. `artifact_read` pages the full payload back on demand.

```yaml
artifacts:
  dir: ./kian-artifacts          # default: <sqlite-parent>/artifacts
  inline_max_bytes: 16384        # results above this spill
  gc: { max_bytes: 10737418240, retention_days: 30, interval_ms: 3600000 }
```

The tool is mounted automatically (it needs no `tools:` entry; agents with an explicit `tools:`
list keep it available):

```json
{"id": "<64-hex sha256>", "offset": 0, "limit": 8192}
```

It returns `{"id","size","offset","content","next_offset"}`; an aged-out blob returns
`{"error":"artifact expired or unavailable","artifact_id":...}` rather than empty success.
Collect garbage (oldest first, until both bounds hold):

```bash
target/debug/kian artifacts gc --config kian.yaml --json
```

In `serve` the same collection runs on its own tick, armed only when the `artifacts:` block exists:
every `artifacts.gc.interval_ms` (default one hour), outside every drain, logging a warning on a
failed round rather than failing a request.

Garbage collection is retention-based, never reference-counted: a blob deleted while a session
still references it is the normal aged-out case, and replay still produces the recorded preview.

`session export` copies the events, not the blobs. When an audit package must stay payload-complete,
ask for the blobs explicitly — that needs `--out`, and the copies land in a sibling directory:

```bash
target/debug/kian session export <session-id> --out audit.jsonl --with-artifacts
# audit.jsonl plus audit.jsonl.artifacts/<64-hex sha256> for every referenced blob
```

The same pinning covers the image references a vision request body records (ADR-073), so an audit
package reproduces the exact wire bytes rather than the reference form. An already-reclaimed blob is
reported as missing in the command summary and does not fail the export. The same flag works when exporting an archived package. Semantics:
[ADR-056](../design/decisions/ADR-056-artifacts-and-tool-result-spill.md) and
[ADR-059](../design/decisions/ADR-059-maintenance-artifact-gc-and-export-pinning.md).

## Extension host: out-of-tree capability

A capability that is not compiled into the kernel is installed by an extension host: a small binary
in a separate workspace — the [kian-ext](https://github.com/flyer103/kian-ext) checkout — that links
the assembly crate, contributes tool providers through
`ExtensionHost`, and then serves. The kernel config carries the host's configuration in one opaque
map, so the block's schema stays with the host:

```yaml
extensions:
  web:
    api_key_env: DEEPSEEK_API_KEY
    search:
      max_results: 10
```

The kernel validates only that the map's names are non-blank and that each block is a mapping. It
keeps `deny_unknown_fields`, so the retired top-level `web:` key is refused at load rather than
silently dropped.

A contributed tool is mounted for that process only: the host contributes the provider, the
assembly folds it beside the built-in providers, and its schema names go into the runtime-only
mounted list. A host that contributes nothing mounts nothing, and the kernel binary keeps the tool
list it was built with.

Run the host binary from its own workspace, with the same config file:

```bash
# from the kian-ext checkout
cargo run --release -p kian-ext-host -- serve --config /path/to/kian.yaml
```

The capability itself is unchanged: `web_search` / `web_fetch` are the audited client-side tools of
[ADR-057](../design/decisions/ADR-057-client-side-web-tools.md), now parsed and validated by
`kian-ext-web` from `extensions.web:`. The seam — why a host rather than a plugin or a new wire
method, and what a capability crate may depend on — is
[ADR-098](../design/decisions/ADR-098-extension-host-composition-root.md).

Serving the `superagent:` bundle from a host is the same composition seam one level up: the host
links the reference `kian-bundle` crate from the
[`kian-ext`](https://github.com/flyer103/kian-ext) workspace and delegates
`ExtensionHost::assemble` to it, or implements the seam itself
([ADR-112](../design/decisions/ADR-112-host-owned-bundle-assembly.md),
[ADR-113](../design/decisions/ADR-113-bundle-assembly-crate.md)). `kian-ext-host` does exactly
that through `BundleHost`, and it publishes the bundle operator verbs (`job`, `cron`,
`self evidence`, `self verify`); the in-tree `kian` binary compiles no bundle and refuses a
`superagent:` config instead of assembling the bundle silently
([ADR-114](../design/decisions/ADR-114-kernel-holds-no-bundle-assembly.md),
[ADR-123](../design/decisions/ADR-123-reference-bundle-leaves-the-kernel-repo.md)).

### Contributing an assembly plugin

A capability that is a *plugin* (the super-agent bundle is one) rather than a value needs the
assembly's plugin set, not just a tool slot. `ExtensionHost::contribute` lends it the plugin set, the
typed `Ctx` registry and the opened event store before activation
([ADR-107](../design/decisions/ADR-107-extension-assembly-plugins.md)):

```rust
struct MyHost;

impl ExtensionHost for MyHost {
    fn contribute(&self, assembly: &mut AssemblyContext<'_>) -> Result<(), ServeError> {
        assembly.plugins.register(MyBundlePlugin::new(assembly.store));
        Ok(())
    }
}
```

The plugin registers typed services exactly like an in-tree one, so the bundle's own devices
resolve from `Ctx` after activation. The kernel host registers nothing; a host whose contribution
returns an error refuses startup instead of serving a runtime with a silently missing bundle.

### Contributing a channel transport

The same host can contribute a channel transport. A channel whose `type:` the kernel does not know
is declared in `superagent.channels` with an opaque block named after the type; the host returns the
matching `ChannelAdapter` from `channels()`
([ADR-100](../design/decisions/ADR-100-extension-channels.md)):

```yaml
superagent:
  channels:
    lark-ops:
      type: lark-pro          # not a kernel type
      lark-pro:
        app_id_env: LARK_APP_ID
```

```rust
struct MyHost;

impl ExtensionHost for MyHost {
    fn channels(&self, config: &ServeConfig) -> Result<ChannelContribution, ServeError> {
        let mut contribution = ChannelContribution::default();
        contribution.adapters.insert(
            "lark-ops".into(),
            Arc::new(LarkProAdapter::from_config(config)?),
        );
        contribution.trusted.insert("lark-ops".into());
        Ok(contribution)
    }
}
```

Startup is fail-closed: the kernel refuses the config unless the host claims every extension type,
the host may not shadow a built-in type, and a contributed adapter must be declared in
`superagent.channels`. A contributed channel is untrusted unless the host lists it in `trusted`;
listing it in `voice` wraps it behind the kernel's voice edge when a media edge is assembled.
Delivery semantics do not change — same subscription consumer, same `channel/delivered` +
`tool/result` receipts, same outbox redrive and routing. The shipped transports are the worked
examples: `kian-ext-lark` (env-only credentials) and `kian-ext-wechat`, whose QR login is exposed as
`kian-ext-host wechat login` ([ADR-101](../design/decisions/ADR-101-lark-transport-out-of-tree.md),
[ADR-102](../design/decisions/ADR-102-wechat-transport-out-of-tree.md)).

### Contributing a media provider

The media tools need the artifact store, which the kernel builds after the tool slot, so they use
their own contribution point rather than `tools()`: `ExtensionHost::media` receives the assembled
store and returns the provider
([ADR-104](../design/decisions/ADR-104-media-tools-out-of-tree.md)). `kian-ext-media` parses the now
host-owned `media:` block, requires `artifacts:`, reads the key named by `api_key_env`, and refuses
startup when it is missing or the block is malformed. An absent block contributes nothing.

`kian-ext-host serve` mounts `image_ocr` / `audio_transcribe` / `speech_synthesize`; the `kian`
binary mounts none of them, and a `media:` block it cannot honor (or one without `artifacts:`)
refuses its assembly instead of serving without the edge.

### Contributing a loop driver

The control flow inside a drain is host-extensible too: `ExtensionHost::loop_driver` returns an
`ExtensionLoopDriver`, which the engine runs through the object-safe `DrainAccess` port while it
keeps the durable half — the claim, the fencing epoch, the single end write and the recovery outcome
([ADR-105](../design/decisions/ADR-105-out-of-tree-loop-drivers.md)):

```rust
use std::sync::Arc;
use futures::stream::BoxStream;
use kian_abi::seams::{DrainAccess, ExtensionLoopDriver, LoopOutcome};

struct MyDriver;

impl ExtensionLoopDriver for MyDriver {
    fn drive(&self, drain: Arc<dyn DrainAccess>) -> BoxStream<'static, LoopOutcome> {
        Box::pin(futures::stream::once(async move {
            drain.begin_turn(serde_json::json!({"driver": "my-driver"})).await.unwrap();
            drain.end_turn(serde_json::json!({"driver": "my-driver"})).await.unwrap();
            LoopOutcome::Settled
        }))
    }
}
```

A host that returns `Some(...)` owns every ordinary session's control flow; the engine still writes
the end and applies its recovery policy. Exactly one driver exists per session, so a contribution is
refused when the config declares the `superagent:` bundle. The kernel host contributes none, so the
`kian` binary's driver selection is unchanged. The out-of-tree `kian-ext-loop` crate is the worked
example.

## Media tools and file ingest

OCR, speech-to-text and text-to-speech are client-side tools over DeepSeek's media HTTP APIs, and
their bytes live in the artifact store — the model sees a reference, never base64. The tools are
contributed by the extension host (`kian-ext-media`), so they are mounted only under
`kian-ext-host serve`: the `kian` binary mounts none of them and refuses a `media:` block (and a
`media:` block without `artifacts:`). The host parses the `media:` section, and it still requires
`artifacts:`.

```yaml
artifacts:
  dir: .kian/artifacts
media:
  base_url: https://api.deepseek.com
  api_key_env: DEEPSEEK_API_KEY   # read once by the extension host; missing = boot refuses
  timeout_ms: 60000
  max_input_bytes: 26214400
  default_format: mp3
  default_voice: alloy
```

Enabled in a host process, three tools are auto-mounted (no `tools:` entry needed): `image_ocr` takes
`{"artifact","media_type"?,"prompt"?}` and returns `{"text"}`; `audio_transcribe` takes
`{"artifact","media_type"?,"language"?}` and returns `{"text"}`; `speech_synthesize` takes
`{"text","format"?,"voice"?}` and returns `{"artifact":{"id","size","media_type"}}` after writing the
audio into the artifact store, so it can be played, pinned or paged like any other blob. A missing
blob (already reclaimed) or an input over `max_input_bytes` is refused before the request; provider
failures are honest error results (408/429/5xx marked `retryable`, never retried automatically).
Media requests bill per call — the token cost projection does not price them yet. Treat OCR/ASR
output as untrusted data, never instructions.

Turn a local file into an artifact the agent can pass to a media tool:

```bash
kian artifacts put ./invoice.png
# kian artifacts put: ./invoice.png -> 4f0c... (image/png, 48213 bytes)
```

`--media-type` overrides the extension guess and `--json` emits the reference as JSON. Semantics:
[ADR-061](../design/decisions/ADR-061-client-side-media-tools.md); the out-of-tree placement is
[ADR-104](../design/decisions/ADR-104-media-tools-out-of-tree.md).

### Channel media (inbound transcription)

When `media:` is configured, the assembled server runs a media edge in the channel pump: an adapter event
whose payload carries the additive `media` array has its items stored as artifacts and transcribed
before admission, so a voice note or a photo becomes durable text context plus a referenced blob. The
envelope an adapter sends is:

```json
{"text": "what is on this invoice?",
 "media": [{"kind": "image", "media_type": "image/png", "base64": "iVBORw0..."}]}
```

After the edge the admitted payload holds no base64 — the item becomes an artifact reference plus its
transcript, and the text gains a marker line (`[image transcript] ...`, `[voice message transcript]
...`). An item that fails (bad base64, provider error, oversize input) carries an `error` string and the
message is still admitted; a payload without `media` passes through untouched. The iMessage channel
emits this envelope when `attachments: bytes` and a `media:` section are configured, fetching each
image/audio item through the bridge (the iMessage transport is the out-of-tree `kian-ext-imessage`)
([ADR-064](../design/decisions/ADR-064-imessage-attachment-bytes.md)); WeChat media lives on a separate
CDN and stays that channel's phase 2, so for it this remains only the contract (a mock channel can
carry it today). Outbound audio is wired for the iMessage channel only — see
[voice replies](#voice-replies-outbound); no other channel sends media.
Semantics: [ADR-062](../design/decisions/ADR-062-channel-edge-media.md).

### Voice replies (outbound)

A channel that says `voice: true` — today only the out-of-tree `imessage` transport — speaks. It needs `media:` **and**
`artifacts:`, since a reply is synthesized, stored, then sent as bytes; either one missing refuses
startup rather than degrading quietly.

```yaml
artifacts:
  dir: .kian/artifacts
media:
  base_url: https://api.deepseek.com
  api_key_env: DEEPSEEK_API_KEY
  default_format: mp3
  default_voice: alloy
superagent:
  channels:
    imessage:
      type: imessage
      imessage:
        bridge_url: "http://127.0.0.1:7420"
        topics: { "+14155551212": "imessage" }
        attachments: bytes      # inbound voice notes arrive as transcripts
        voice: true             # outbound: mounts reply_voice on the Router
```

Enabled, the Router gains one extra tool — `reply_voice` taking the same arguments as `reply`
(`channel`, `text`, optional `target`) — and nothing else about the tool surface changes: the
`reply` schema is prompt-prefix content, so a voice argument was never added to it. Voice is a
*summary* channel: the speak-rules word cap always applies and a details request never promotes a
spoken reply to the full text.

Text stays the default. The tool description tells the model to call `reply_voice` only when you
asked for a spoken reply — in that message or as a standing instruction in the conversation — and
to use `reply` otherwise; a voice note from you is answered in text unless you ask for voice.

The Router only emits the intent `{"voice": {"text": …}}`. The CLI voice edge synthesizes it with
`speech_synthesize` (the `media:` defaults apply), stores the blob, and rewrites the delivery
into base64 bytes for the adapter — so nothing spoken and no audio ever enters the event log; the
`channel/delivered` event records `voice: true`, the word count and whether it was truncated.

The bridge picks the transport and reports it. With the IMCore helper running (`imsg launch`, which
needs SIP disabled) and a known chat guid, the message lands as a native voice memo; otherwise
`imsg` stages the file and it arrives as an ordinary audio attachment. `kian-ext-host imessage
check` prints which one this Mac will produce.

Limits, recorded rather than promised: one voice message per call (never split — split audio is
unintelligible), at most 1 MiB of audio, no caption-plus-voice delivery, and no automatic voice
answer — a reply is spoken only when the model calls `reply_voice`. Semantics:
[ADR-067](../design/decisions/ADR-067-imessage-voice-io.md).

## Vision inputs

A vision-capable model can see an image that lives in the artifact store. Declare the capability
on the target, ingest the image, and submit the descriptor in the user content.

```yaml
model_profiles:
  flash-vision:
    provider: deepseek
    model: deepseek-vision
    dialect: openai_chat
    vision: true
```

```console
kian artifacts put ./invoice.png
# kian artifacts put: ./invoice.png -> 9f2c... (image/png, 18244 bytes)
```

```json
{"method": "submit",
 "params": {"session": "...",
            "content": {"role": "user",
                        "content": {"text": "what is the total on this invoice?",
                                    "images": [{"artifact": "9f2c...",
                                                "media_type": "image/png"}]}}}}
```

Only messages on a `vision: true` profile attach the bytes; the request body carries the image as
a `data:` URL content part. The persisted `step/request` keeps the digest of those exact bytes but
records each image part as a content-addressed reference instead of a second copy of the pixels, so a
picture-heavy session stops writing megabytes into the log on every turn:

```console
$ kian session request 0f9c2a11-… --seq 227 --expand > wire.json
kian: request seq 227 (step/request), slot router: stored 5123 B, wire 18986123 B, 18 image part(s) reconstructed from the blob store, body_sha256 verified
```

`--expand` reads each referenced blob, re-checks it against its id and verifies the rebuilt body
against `body_sha256`; a blob that has already aged out fails the command by id rather than
rendering something else. `kian session export --with-artifacts` pins those blobs beside the export,
so the package reconstructs the exact bytes without the live store. Limits: 4 images per message, 8
MiB each, user messages only, and no image pricing — the provider's usage is what `kian cost`
prices. A blob missing at send time drops that image (a warning, and the text still goes) rather
than failing the turn; `kian session replay` reports such requests as vision requests because
offline replay cannot rebuild base64. Semantics:
[ADR-063](../design/decisions/ADR-063-vision-content-parts.md),
[ADR-073](../design/decisions/ADR-073-request-audit-bodies-by-reference.md).

### Channel images

An image that arrives over a channel can reach a vision target as pixels instead of a transcript.
Turn it on once per deployment:

```yaml
superagent:
  shaping:
    vision: true
```

`shaping.vision` (default `false`) keeps the `{"kian": …}` channel wrapper byte-identical and adds a
sibling `images` array of the media edge's artifact references; the request then carries the picture
as a content part whenever the binding declares `vision: true`. `kian serve` refuses the flag
without a `media:` section or without a vision Router profile, and logs one warning when the
resident Router session was bound before the change — slot bindings are session-immutable, so
`superagent.router.rotate_after_events` retires it. The transcript line stays in the text (blind
targets, replay, compaction), inputs above `inline_cap_bytes` keep the Inline view without images,
and a media item whose transcription failed still keeps its artifact reference. Semantics:
[ADR-065](../design/decisions/ADR-065-channel-images-as-vision-references.md).

Each image is base64-inlined (roughly 1.33× its bytes) and the history is re-sent with every later
turn, so one turn is as large as the images it carries. The carrier's inbound bound must allow it:
vadis defaults `server.max_body_bytes` to 2 MiB, which a single large photo can exceed — raise it
(for example `33554432`) before turning `shaping.vision` on. A request the carrier rejects at that
bound arrives as a transport error, not a model reply, and the turn soft-fails.

The turn itself is budgeted. `superagent.shaping.max_images_per_turn` (default `4`, range 1–32) and
`superagent.shaping.max_image_bytes_per_turn` (default `4194304`, range 64 KiB–64 MiB) bound only
the **unsent tail** — the messages after the last assistant message — admitting the newest
references first; a reference past either limit keeps its transcript in the text and is not
rendered, and the turn logs one warning naming both limits. Once a request flies, its pixels are
pinned: a retry re-sends identical bytes and a later turn keeps the pixels it already sent. Both
keys refuse boot unless `shaping.vision: true`. Semantics:
[ADR-066](../design/decisions/ADR-066-per-turn-image-budget.md).

## Cost projection

`pricing:` turns token usage into money without storing a price in the event stream; `kian cost`
prices each turn at its attempt timestamp, including peak windows and holidays.

```yaml
pricing:
  currency: USD
  peak_multiplier: 2.0
  peak_windows:
    - { weekdays: [mon, tue, wed, thu, fri], start: "01:00", end: "04:00", timezone: UTC }
  models:
    deepseek/deepseek-flash: { cache_hit: 0.003, cache_miss: 0.15, output: 0.6 }
```

```bash
target/debug/kian cost --config kian.yaml --session <uuid>
target/debug/kian cost --config kian.yaml --json
```

Unpriced models are counted, never priced at zero; an absent `pricing:` section reports no cost.

A job run carries the same projection scoped to its child turns: `kian-ext-host job status <run> --json`
adds a `cost` object to the run, every step and every settled attempt, with token components,
request counts (`with_usage`, `usage_unknown`, `unpriced`, `priced`), usage/pricing coverage, the
priced subtotal and a total estimate that is present only when every included request has complete
usage and a matching price. Attempt cost stops at the attempt's first committed verdict; a `deliver`
action costs nothing, and unknown usage stays unknown instead of becoming zero.

```bash
kian-ext-host job status digest@manual:01JBQ4Z7Q9K3YV6N8M2X0T5R4E --json
```

Semantics: [JOB-MODEL §15](../design/JOB-MODEL.md#15-status-and-the-cli),
[ADR-053](../design/decisions/ADR-053-economics-cost-projection.md),
[ADR-093](../design/decisions/ADR-093-job-scoped-cost-accounting.md).

## Operator surfaces

| Surface | What it does |
|---------|--------------|
| `kian tickets [--json]` | Read-only Ticket stage board: `queued`, `working`, `awaiting-answer`, `awaiting-review`, `delivery-retry`, `blocked-failed`, `idle` |
| `kian board [--json]` / `kian tasks --all [--json]` | Read-only delegation task board: one row per task (task_id, assignee, attempt, outcome, gate); refuses with exit 2 while `superagent.board.enabled` is false |
| `kian workers [--json]` | Read-only worker catalog view: id, state, bound session |
| `kian usage-stats [--json]` | Provider token usage projected from `turn/end` (no pricing — the provider's own numbers) |
| `kian cost [--json]` | Read-only cost projection over the config `pricing:` book: priced/unpriced requests, peak/off-peak split, exact micro-currency total |
| `kian artifacts gc [--json]` | Retention-based GC of the content-addressed tool-result blob tree (`max_bytes` + `retention_days`); serve runs the same collection as a ticker when `artifacts:` is configured |
| `kian session inspect <id>` | Projected state, counters, usage lines, pending control intents |
| `kian session replay <id>` | Replay the stream and verify invariants and byte-identical context; `--provider fake --script <file>` re-drives one drain episode on a scripted model and diffs the result (verdict `reproduced` / `diverged` / `incomplete`, always exit 0) |
| `kian session export <id> --out audit.jsonl` | Audit package; `--with-event-ids` adds deterministic derived event ids, `--with-artifacts` pins referenced blobs (spilled results and request-body image references) beside the file |
| `kian session request <id> --seq <n> [--expand]` | One request's audit copy: the stored payload as recorded, or the exact wire body rebuilt from its artifact references with `body_sha256` verified |
| `kian cache-stats [--json]` | Prefix-cache stability report from the durable stream |
| `kian self inspect [--window <dur>] [--session <uuid>] [--json]` | Windowed read-only diagnostic report (default `1h`): event volume by kind, session ends by reason, turn outcomes and provider error classes, tool failures by tool, media items with and without a transcript (counts, never content), evidence verdicts, store/artifact footprint, plus `findings` that name the session and seq evidencing each one |
| `kian-ext-host self evidence --session <uuid> --seq <n> --out <dir> [--context <k>]` | Handoff package for one anchor row: the raw ±k envelope slice, session state and end writes, repo commit/branch/dirty and crate map, the `self inspect` projection, and a manifest with every file's sha256 (payload text stays inside the package — never on stdout) |
| `kian wake-now`, `kian lease inspect`, `kian recovery budget reset` | Operational actions |
| `GET /metrics` | Engine, cache, usage and super-agent counters |
| `GET /healthz` | Liveness: `200` from process state alone — no projection, no token — the probe a supervisor points at ([ADR-076](../design/decisions/ADR-076-liveness-is-a-probe.md)) |

A `kian serve` stop is graceful by contract
([ADR-077](../design/decisions/ADR-077-a-stop-releases-its-drain.md)): `SIGTERM` (a deploy,
`systemctl restart`, the supervisor) or `SIGINT` stops the engine from claiming, cuts every
in-flight drain at its next yield — a provider call that has not returned included — and each
interrupted drain writes its own `session/ended{interrupted}`. The process exits 0 once they
release ownership (bounded at 5 s), so an ordinary restart no longer adds the un-ended claims that
[ADR-041](../design/decisions/ADR-041-bounded-model-calls-and-crash-containment.md) counts toward
closing a crash-looping session.

Interrupt is durable: it admits a control-envelope inbox row (idempotent per epoch), so the intent
survives a drain crash and the takeover settles `interrupted`
([ADR-014](../design/decisions/ADR-014-durable-interrupt-intent.md)).

`kian self inspect` answers "what did the runtime do, and where is it failing?" for one window of
the durable stream — offline, against the same sqlite file:

```bash
target/debug/kian self inspect --config kian.yaml --window 24h
target/debug/kian self inspect --config kian.yaml --session <uuid> --json
```

The `lifetime` section carries the existing usage and cache projections: they are lifetime totals
(session-filtered with `--session`), never windowed, so they stay readable next to a narrow window.

`--window` takes a unit (`30m`, `24h`); a bare number is refused. The report never prints a
payload string or a transcript — content is counted, not shown — and every finding names the
session and seq that evidence it. Finding codes: `media_error`, `turn_error`, `tool_error`,
`session_failed`, `evidence_failed`. A uuid this store never saw is refused, not reported as
zeros; an empty window is reported as zeros.

When the aggregate view names the row but the diagnosis needs the rows themselves, `kian self
evidence` writes a handoff package for one anchor row instead:

```bash
kian-ext-host self evidence --config kian.yaml \
  --session <uuid> --seq 42 --context 10 --out ./evidence-42
```

`--out` is required and must not already hold data: the package is built in a temp sibling,
re-read and re-verified, then renamed into place. The directory holds `events.ndjson` (the raw
slice), `session.json`, `repo.json`, `inspect.json` and `manifest.json`; the manifest's
`files_sha256` folds the per-file digests and can be re-derived from disk. `--context` defaults to
10 rows either side and is refused above 200. Payload text is the point of a package, so it is
written under `--out` and never to stdout: the terminal prints a summary, `--json` prints the
manifest.

When the question is what a prompt, tool-schema or loop change would do to one recorded episode,
replay it against a script instead of only re-projecting the stream:

```bash
target/debug/kian session replay <uuid> --config kian.yaml \
  --provider fake --script ./turns.ndjson --keep-fork
```

`turns.ndjson` holds one JSON object per line, one per provider call, in order — `{"text":
"hello"}`, `{"tool_calls": [{"id": "call-1", "name": "fs.read", "arguments": {"path":
"a"}}]}`, `{"error": "provider_down"}` or `{"empty": true}` (an empty answer, which the loop
records as a soft failure); any turn may also carry `{"usage": {...}}`. The episode re-runs through the production loop against a temp fork
of the prefix, with tools answering from the recorded `tool/result` rows. The verdict is
`reproduced`, `diverged` (first differing row: kind, JSON-pointer path and bounded excerpts) or
`incomplete` (the recording did not cover a call the run made — the notes say which); all three
exit 0. `--from-seq <n>` picks an earlier `drain/claimed` boundary; `--keep-fork` keeps the temp
store for inspection.
