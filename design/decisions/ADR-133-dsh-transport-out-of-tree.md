# ADR-133 — DSH as an out-of-tree kian channel

- **Status**: accepted (owner gate 2026-12-05; one-change delivery)
- **Date**: 2026-12-05
- **Supersedes**: none
- **Related**: [ADR-100](ADR-100-extension-channels.md) (extension channels),
  [ADR-103](ADR-103-imessage-transport-out-of-tree.md) (iMessage transport, the closest precedent),
  [ADR-089](ADR-089-channel-delivery-idempotency.md) (delivery keys),
  [ADR-081](ADR-081-channel-dedupe-across-session-incarnations.md) (admission dedupe),
  [CHANNEL-DSH](../CHANNEL-DSH.md) (the normative contract this ADR motivates),
  [CHANNEL-IMESSAGE](../CHANNEL-IMESSAGE.md)
- **Deciders**: owner

## Context

The owner runs kian on a remote host and uses the DeepSeek Harness (DSH) desktop app on a Mac. They
asked whether DSH can serve as kian's client the way Messages.app serves the iMessage channel: type
in a panel, get the Router's reply in the same panel, without losing messages when either side is
closed or asleep.

What exists today:

- The kernel's channel seam is the only inbound path into a session: an adapter's
  `subscribe()` stream, admitted with `chan:<channel>:<event_id>` dedupe and answered through the
  Router's tools and the outbox ([ADR-100](ADR-100-extension-channels.md), [ADR-081](ADR-081-channel-dedupe-across-session-incarnations.md)).
- An out-of-tree host (`kian-ext-host`) assembles extension channel types; the kernel fails closed
  on a declared-but-missing type and on a contributed-but-undeclared channel
  ([ADR-100](ADR-100-extension-channels.md)).
- The iMessage channel already solves the same topology on the same machine: a loopback bridge
  daemon, an SSH remote forward initiated by the Mac, a token file, an adapter that dials out, and
  two allowlists ([CHANNEL-IMESSAGE](../CHANNEL-IMESSAGE.md)). That design is proven in production
  and is the template to follow.
- DSH's plugin API (0.2.2-rc.5) can carry this: a host plugin registers exact HTTP routes with the
  raw request/response (SSE works), and a browser client bundle can register both an app-wide main
  panel (`main` keyed slot plus a `sidebar.panellist` entry, selected with
  `ctx.layout.selectPanel`) and a right-sidebar tab (`sidebarRightTabs` plus
  `sidebar.right.pane.tab`), then talk to those same-origin routes. DSH does **not** authenticate
  plugin routes, and the plugin API carries no version gate.

Constraints that shape the decision:

1. The kian host and the Mac share no filesystem, so a spool on one side is not visible to the
   other. Transport must be HTTP over an SSH forward that the Mac initiates.
2. DSH is not a daemon: it is closed for hours, and the Mac sleeps. A transport that lives inside
   the plugin process loses every message produced while DSH is closed, because the kernel outbox
   retries six times over ~62 s and then parks with no automatic re-drive.
3. A kian Router reply can be produced at any time, and the same 62 s park horizon applies to it.
   The adapter must therefore be able to accept a delivery durably before the far side is reachable.
4. The kernel must not grow channel-specific code: new capability grows config-first, then plugin,
   then seam, core primitive last (the narrow waist).

## Decision

**D1 — The DSH channel is a four-part topology, all outside the kernel.** DSH panel (the
`dsh-kian` plugin) ⇄ a Mac daemon (`kian-ext-dsh-bridge`) ⇄ SSH remote forward ⇄
`kian-ext-dsh-channel` inside `kian-ext-host serve` on the kian host. The kernel sees an ordinary
extension channel of type `dsh`; the seam, admission, receipts, outbox, routing, shaping and trust
handling stay kernel-owned.

**D2 — The durable queue lives in a Mac daemon, not in the plugin process.** The bridge owns one
SQLite database with the panel timeline; the plugin is a view over it plus a same-origin proxy. This
is the direct consequence of constraint 2: a plugin-host queue would have to fail every send while
DSH is closed, and those failures would park in the kernel outbox and be lost. The daemon also
carries the token, so the browser never sees it.

**D3 — The adapter is store-and-forward and the receipt is honest about it.** `send()` writes to a
local spool and returns a receipt; `channel/delivered` therefore means *durably queued*, not
*rendered in the panel*. Without this, a reply produced while the Mac sleeps hits the 62 s park
horizon and is lost. The spool drains when the bridge returns, retaining for 7 days and bounding at
2000 rows so a full queue fails loudly instead of lying.

**D4 — Idempotency is by key, never by content.** The adapter derives `client_id` from the
delivery key when the kernel supplies one, otherwise mints a UUID per delivery; the bridge keeps
`UNIQUE(client_id)` for the row's retention (30 days) and answers a repeat with the recorded row.
Inbound events carry a bridge-minted `event_id` that the kernel dedupes on. Two intentionally
identical replies are never collapsed, which content hashing would do.

**D5 — The channel is trusted.** Its only sender path is the owner's DSH panel on the owner's Mac,
so the trust boundary is the macOS user account plus the bridge's loopback listener and bearer
token. A same-UID local process is inside that boundary by construction (it can read the `0600`
token file anyway); this is documented, not defended, exactly as with the iMessage bridge. Because
DSH leaves plugin routes unauthenticated, the plugin adds its own origin/header guard for
browser-origin requests, and the token never enters the renderer.

**D6 — No kernel prompt change.** The judge prompt names only the WeChat and iMessage target shapes
and is prompt-prefix content, so adding a dsh sentence would churn the `policy_version` fingerprint
for every new session. Instead the inbound payload carries an explicit `reply_target` object and
the adapter resolves the model's target leniently — null/absent defaults to the channel's sole
configured conversation, and a conversation outside the configured topics is refused. A prompt
clause remains a possible follow-up, not part of this decision.

**D7 — Structured deliveries are rendered to text by the adapter.** The panel is a text surface and
existing adapters reject structured content, so the adapter renders the validated
`background`/`changes`/`verification` payload as labelled plain text (or fails the delivery
before queueing if the shape is not accepted).

**D8 — All three slices ship in one change, in a fixed order.** S1 transport (the two crates, host
wiring, `dsh check`, L1/L2 tests), S2 panel (the plugin and its L2 proxy tests), S3 deploy and
proof (LaunchAgents, binary-then-config rollout, L3 runs, runbook and docs). The owner asked for a
single rollout; the slices keep the change reviewable and the deploy order safe, and the binary
must land before the config that names `type: dsh` because the kernel fails closed otherwise.

**D9 — The panel has two mounts over one conversation.** The plugin registers the app-wide main
panel (root-scoped `main` keyed slot, opened from a `sidebar.panellist` entry carrying the same id)
and the right-sidebar tab (`sidebarRightTabs` plus `sidebar.right.pane.tab`). The owner asked for
both placements. The view is one component and the rows are one bridge timeline; each mount keeps
its own store and stream, so no cross-instance coordination is needed.

**D10 — The DSH plugin lives in its own repository (`dsh-kian`).** The transport crates stay in the
`kian-ext` Rust workspace ([ADR-100](ADR-100-extension-channels.md)); the plugin is an npm-shaped
DSH extension whose lifecycle follows the unversioned DSH client API rather than the cargo
workspace. Keeping it out preserves `kian-ext` as a Rust-only workspace with one CI shape, and the
plugin installs with `dsh plugin add` like `dsh-side-chat`. The two sides share no source: their
contract is already frozen as the bridge ABI (§3.2 of [CHANNEL-DSH](../CHANNEL-DSH.md)).

## Adversarial review

- **Crash between spool insert and receipt.** The kernel retries and creates a second spool row
  (second UUID), so the panel can show one duplicate. Accepted and recorded as a bounded gap; the
  alternative (accepting the delivery without durability) loses the message outright.
- **Crash between bridge insert and adapter read cursor.** Inbound rows are replayed from the tail
  and the kernel's `event_id` dedupe absorbs them; admission is the authority, not the cursor.
- **Bridge database replaced or pruned.** The adapter audits a `gap` and continues from the
  bridge's next seq; it never fabricates rows. Old messages are lost honestly, with counters.
- **Token rotation.** Both sides answer `401`; the adapter pauses 30 s and accumulates in the
  spool, inbound backs off; `dsh check` reports unauthorized. No silent acceptance.
- **Mac asleep / tunnel down.** Sends spool, reads back off, nothing is lost within the retentions;
  the panel shows an unreachable banner driven by health.
- **DSH closed.** The bridge queues `out` rows and the panel renders them on reopen. Inbound has no
  sender while the panel is closed, which is correct: there is no remote party.
- **Disk full / read-only spool.** `Unavailable` reaches the kernel outbox, which retries and then
  parks; the operator sees a real failure. A full bridge database is `503 bridge_unavailable`
  (retry-safe), which the spool absorbs.
- **Ordering.** One flusher per channel, FIFO; the bridge appends serially, so one conversation
  keeps kian's send order. Cross-direction ordering is the timeline's `seq`.
- **Trust widening.** A trusted channel can carry confirmation answers. The panel therefore speaks
  with owner authority; the guard is the macOS user account, the loopback listener and the token,
  and the plugin route guard blocks browser-origin CSRF. The alternative (untrusted) would mark
  every panel message with a trust bit the Router must then treat as hostile, which contradicts the
  deployment model.
- **Plugin API drift.** The plugin API is unversioned; a DSH upgrade can break the panel. The
  transport does not depend on it (the bridge and adapter are independent processes), so the failure
  mode is a missing UI, not a lost channel.
- **Clock skew.** All dedupe is id-based; timestamps are the bridge's wall clock and are display
  only.
- **Retention gaps.** The bridge prunes after 7/30 days and the spool after 7 days; a message older
  than that is dropped with an audit line. This is a promise, not a bug.

## Alternatives considered

- **A control-plane client (panel talks to `/rpc` + SSE directly).** Smallest change and no VPS
  deployment, but it is not a channel: no admission, no `channel/delivered`, no outbox, and the
  Router's `reply` has no working target for it. Rejected as the destination; its panel code is
  what S2 becomes once the transport exists.
- **The plugin process hosts the bridge.** Rejected: the kernel would fail every send while DSH is
  closed and park them after ~62 s, which is exactly the loss this design exists to prevent.
- **A Node daemon instead of Rust.** Rejected: the Mac's node path drifts with `fnm`, a LaunchAgent
  pinning it is fragile, and the Rust daemon reuses the iMessage bridge's SQLite/axum shape, its
  test patterns and the kian-ext CI.
- **The plugin inside the `kian-ext` workspace (`contrib/dsh-kian`).** Rejected: the plugin is an
  npm-shaped DSH extension with a JS bundle and a `dsh.bundle.patch`, needs no Rust, and releases
  with the DSH client API; a separate repository keeps kian-ext Rust-only and one CI shape (D10).
- **Content-hash idempotency.** Rejected: it collapses intentionally identical replies and gives no
  stable id to report.
- **Adding a dsh target clause to the kernel judge prompt.** Rejected for this change: it changes
  the prompt-prefix fingerprint for every session. The payload `reply_target` plus lenient
  resolution gets the same behaviour without a kernel byte change.
- **In-tree channel crate.** Rejected: channels are out of tree by ADR-100; the kernel must not
  learn DSH specifics.

## Consequences

- Positive: DSH becomes an iMessage-shaped client with durable, id-deduped delivery in both
  directions; no kernel change; the transport is removable by deleting a channel and a subscription.
- Positive: the topology reuses the operational shape already proven for iMessage (loopback bridge,
  Mac-initiated SSH forward, token file, LaunchAgent).
- Negative: an extra hop (panel → plugin → bridge → tunnel → adapter) and two more long-lived
  processes to run; the plugin API is unversioned; the adapter spool adds a second durability layer
  whose crash window can duplicate one message.
- Negative: trusted channel widens the confirmation answer surface to the panel; the boundary is the
  macOS account and the token, documented in [CHANNEL-DSH §8](../CHANNEL-DSH.md).
- Operational: a VPS binary redeploy of `kian-ext-host` before the config change; two new Mac
  LaunchAgents; a new token secret in two places.

## Non-goals

Attachments, media, voice, multiple conversations, remote panel access, more than one owner,
editing/deleting/reacting to messages, typing indicators, push notifications, markdown rendering,
kernel prompt changes, and any change to the opposite-direction DSH LoopDriver
(`kian-ext-dsh`).

## Slices

- **S1 — transport.** `kian-ext-dsh-channel` (adapter, receive/send mappings, spool, driver,
  `dsh check`) and `kian-ext-dsh-bridge` (ABI, queue, dedupe, panel timeline), host wiring in
  `kian-ext-host/src/channels.rs`, L1/L2 tests. Acceptance: [CHANNEL-DSH §12](../CHANNEL-DSH.md)
  adapter/bridge/host rows.
- **S2 — panel.** The `dsh-kian` plugin: guarded same-origin proxy, client bundle, both mounts
  (app-wide main panel + right-sidebar tab), L2 proxy tests. Acceptance: plugin rows plus the local
  round trip.
- **S3 — deploy and prove.** LaunchAgents and token, binary-then-config rollout, plugin install,
  L3 runs, `docs/runbook-dsh-kian.md`, `docs/advanced.md` channels section, README pointer.
