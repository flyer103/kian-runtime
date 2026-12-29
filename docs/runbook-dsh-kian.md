# Runbook — DSH channel (design + phase-1 contract)

- **Status**: **phase 1 landed (2026-12-05); first live L3 run 2026-12-05.** The adapter and the
  Mac bridge are out of tree in the kian-ext workspace (`kian-ext-dsh-channel`,
  `kian-ext-dsh-bridge`), the config key is `superagent.channels.<name>.dsh`, and
  `kian-ext-host dsh check` exists and is covered by L1/L2 tests
  ([design/CHANNEL-DSH.md](../design/CHANNEL-DSH.md),
  [ADR-133](../design/decisions/ADR-133-dsh-transport-out-of-tree.md)). The panel is the
  `@flyer103/dsh-kian` plugin in its own repository. §7 records what the L3 run verified and
  what remains unverified.
- **Scope**: how a DSH panel message reaches `kian-ext-host serve`, the Mac-side bridge that
  makes it possible, the transport, the token discipline, and the failure modes operators actually
  hit. The panel is a channel client: DSH runs no kian model, session or trajectory of its own.
- **Owner docs**: semantics and the bridge ABI live in
  [design/CHANNEL-DSH.md](../design/CHANNEL-DSH.md); the why in
  [ADR-133](../design/decisions/ADR-133-dsh-transport-out-of-tree.md). This file never restates the
  contract — it is the step-by-step. Do not confuse it with [docs/runbook-dsh.md](runbook-dsh.md),
  which is the `dsh` external-harness LoopDriver bridge
  ([design/HARNESS-BRIDGE.md](../design/HARNESS-BRIDGE.md)) — a different integration with the
  opposite direction.

## 1. The shape, in one paragraph

The DSH desktop app loads the `dsh-kian` plugin, which contributes a main-area panel and a
right-sidebar tab. Each mount talks to the plugin's **own host routes** on the DSH web server
(same-origin, `/dsh-kian/api/...`); the plugin host holds the bridge token and proxies to
**a small daemon on the same Mac** (`kian-dsh-bridge`) over loopback HTTP. That daemon owns a
durable SQLite queue and answers five protocol-1 routes. `kian-ext-host serve` — on the Linux
server — holds a `type: dsh` channel whose adapter long-polls the bridge through an SSH
remote-forward and posts replies back into the same queue. The panel sees an ordinary chat; kian sees
an ordinary channel. A second, independent forward (`-L 7433`) exposes the server's read-only
worker board to the plugin, so the panel can show a worker badge without a model turn. The
transport is out of tree: `type: dsh` is extension-claimed, so the kernel binary alone refuses
it and the server leg must run `kian-ext-host serve` from the kian-ext workspace.

```
DSH desktop app
  └─ dsh-kian plugin (host proxy ⇄ client bundle: main panel + right-sidebar tab)
        │ loopback HTTP + bearer token (the token never reaches the renderer)
        ▼
  kian-dsh-bridge   (LaunchAgent, 127.0.0.1:7421, SQLite queue, 7/30-day retention)
        ▲
        │  ssh -R 7421:127.0.0.1:7421 <server>
        ▼
  kian-ext-host serve (VPS) ── dsh adapter ── Router / sessions

  dsh-kian plugin (host half) ── ssh -L 7433:127.0.0.1:7433 <server> ── GET /workers
```

**The bridge, not the plugin, is the durable endpoint.** DSH is a terminal: closing the app queues
into the bridge, and reopening it replays history. That is why the bridge is its own LaunchAgent and
not part of the plugin process (contract §2, ADR-133 D2).

## 2. Prerequisites

| Requirement | Detail |
|---|---|
| A Mac | It must be **awake and logged in** while the channel is expected to work. The bridge and the tunnel are LaunchAgents with `KeepAlive`; recovery after sleep is expected but not measured (contract §13.5). |
| The DSH desktop app | 0.2.2-rc.5 verified. The plugin has no version gate against DSH (contract §13.1), so a DSH upgrade can break the panel UI before it breaks the channel. |
| A private transport to the server | The owner's installation already keeps an SSH session to the server; add a **remote** forward for the bridge (`ssh -R 7421:127.0.0.1:7421 <server>`) and a **local** forward for the worker board (`-L 7433:127.0.0.1:7433 <server>`). Tailscale is an alternative. Never expose the bridge publicly. |
| A serve with the worker board | The worker badge needs a `kian-ext-host` built from a kernel that has `GET /workers` (ADR-134); an older binary answers `404` and the plugin reports `workers unavailable`, never `0`. Chat is unaffected. |
| A bridge token file | 0600, at least 32 bytes, the same secret as the server's `KIAN_DSH_BRIDGE_TOKEN`; env-only on the server, never in `kian.yaml`. |
| Loopback only | The bridge refuses a non-loopback `listen` and a token file with group/world bits; the plugin refuses a non-loopback `bridge_url`. Keep both on loopback. |
| A kian-ext build | `kian-ext-host` from the kian-ext workspace is the server binary; the kernel-only binary refuses a `type: dsh` channel by design (ADR-100). |

## 3. Set up the Mac

### 3.1 Create the bridge token

```bash
mkdir -p ~/.config/kian
openssl rand -hex 32 > ~/.config/kian/dsh-bridge.token
chmod 600 ~/.config/kian/dsh-bridge.token
sha256sum ~/.config/kian/dsh-bridge.token   # compare with the server side in §4
```

One file, two readers: the bridge and the plugin. The server holds the same value in
`/etc/kian/kian.env`; the plugin never sees it (the plugin host proxies with it).

### 3.2 Bridge config: `~/.config/kian/dsh-bridge.json`

```json
{
  "version": 1,
  "listen": "127.0.0.1:7421",
  "token_file": "/Users/you/.config/kian/dsh-bridge.token",
  "state_dir": "/Users/you/Library/Application Support/kian-dsh-bridge",
  "conversations": ["main"]
}
```

`deny_unknown_fields`: any extra key refuses startup, so do not carry experiment keys over.
Written as 0600. Omitted fields take the contract defaults (`max_text_bytes` 65536; retention
`in_days` 7, `out_days` 30, `max_rows_per_direction` 5000; catch-up window 200
rows). `conversations` is the receive allowlist **and** the outbound target allowlist: a panel
for a conversation the bridge does not list cannot be declared in `kian.yaml` without failing
`dsh check`.

The bridge creates `bridge.db` (WAL), a `generation` file and the token-mode checks under
`state_dir`. Replacing the database mints a new generation; the adapter sees that as a cursor
reset, not as lost messages it can fabricate.

### 3.3 Plugin config: `~/.config/kian/dsh-kian.json`

```json
{
  "bridge_url": "http://127.0.0.1:7421",
  "token_file": "/Users/you/.config/kian/dsh-bridge.token",
  "kian_url": "http://127.0.0.1:7433"
}
```

`kian_url` is optional and defaults to `http://127.0.0.1:7433`; it is the only input of the
worker badge, which reads the server's `GET /workers` through the local forward. It is never
authenticated with the bridge token — the board is unauthenticated on loopback by design
(API-CONTRACT §2.4).

The plugin reads this path by default; `bridge_url` must be loopback http(s) and the token file
must be 0600, otherwise every route answers `503 plugin_misconfigured` with the path (never the
token). The plugin does **not** take the token from the environment: it reads the same file the
bridge uses, so rotation is one file on the Mac plus one variable on the server.

### 3.4 Install the bridge binary and its LaunchAgent

```bash
cd ~/git/src/github.com/flyer103/kian-ext
cargo build --release -p kian-ext-dsh-bridge
install -m 0755 target/release/kian-dsh-bridge ~/bin/kian-dsh-bridge
~/bin/kian-dsh-bridge --version
```

`~/Library/LaunchAgents/com.kian.dsh-bridge.plist`:

```xml
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key><string>com.kian.dsh-bridge</string>
  <key>ProgramArguments</key>
  <array>
    <string>/Users/you/bin/kian-dsh-bridge</string>
    <string>--config</string>
    <string>/Users/you/.config/kian/dsh-bridge.json</string>
  </array>
  <key>RunAtLoad</key><true/>
  <key>KeepAlive</key><true/>
  <key>StandardOutPath</key><string>/Users/you/Library/Logs/kian-dsh-bridge.log</string>
  <key>StandardErrorPath</key><string>/Users/you/Library/Logs/kian-dsh-bridge.log</string>
  <key>EnvironmentVariables</key><dict><key>RUST_LOG</key><string>info</string></dict>
</dict>
</plist>
```

```bash
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.kian.dsh-bridge.plist
launchctl kickstart -k gui/$(id -u)/com.kian.dsh-bridge      # after any config/token change
curl -s --noproxy '*' -H "Authorization: Bearer $(cat ~/.config/kian/dsh-bridge.token)" \
     http://127.0.0.1:7421/v1/health | jq .
```

A healthy answer carries `protocol: 1`, `database.ready: true`, a `generation`,
`conversations` matching the config, retention, queue depth and counters. The token is never
logged; the log holds one startup line, nothing per message.

### 3.5 Open the transport

`~/Library/LaunchAgents/com.kian.dsh-tunnel.plist` mirrors the iMessage tunnel (port 7421):

```xml
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key><string>com.kian.dsh-tunnel</string>
  <key>ProgramArguments</key>
  <array><string>/usr/bin/ssh</string><string>-N</string>
         <string>-o</string><string>BatchMode=yes</string>
         <string>-o</string><string>ExitOnForwardFailure=yes</string>
         <string>-o</string><string>ServerAliveInterval=15</string>
         <string>-o</string><string>ServerAliveCountMax=3</string>
         <string>-R</string><string>7421:127.0.0.1:7421</string>
         <string>-L</string><string>7433:127.0.0.1:7433</string><string>vultr</string></array>
  <key>RunAtLoad</key><true/>
  <key>KeepAlive</key><true/>
  <key>StandardOutPath</key><string>/Users/you/Library/Logs/kian-dsh-tunnel.log</string>
  <key>StandardErrorPath</key><string>/Users/you/Library/Logs/kian-dsh-tunnel.log</string>
</dict>
</plist>
```

```bash
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.kian.dsh-tunnel.plist
```

On the server the same health JSON must answer on `127.0.0.1:7421` (a remote forward binds the
server's loopback only, which is the whole point). Check both directions from the Mac:

```bash
curl -s --noproxy '*' -o /dev/null -w '%{http_code}\n' http://127.0.0.1:7433/healthz   # expect 200
curl -s --noproxy '*' -H "Authorization: Bearer $(cat ~/.config/kian/dsh-bridge.token)" \
  http://127.0.0.1:7421/v1/health | jq .database.ready                             # expect true
```

The board itself must answer without a token (loopback trust boundary, API-CONTRACT §2.4):

```bash
curl -s --noproxy '*' http://127.0.0.1:7433/workers | jq '{view, offline_after_ms, workers: [.workers[] | {id, state, declaration_stale}]}'
```

### 3.6 Install the plugin and open the panel

```bash
dsh plugin --profile desktop add /path/to/dsh-kian
# then quit and reopen the DSH app: a client bundle is only loaded at startup
```

The plugin contributes two mounts of one conversation: the **main panel** (`main` keyed slot,
selected with `ctx.layout.selectPanel('kian')` or through its sidebar entry) and the
**right-sidebar tab** (`sidebar.right.pane.tab`). Both talk to the same host routes and the same
bridge; each keeps its own store and stream and deduplicates by `seq`. Installing writes the
dependency and `dsh.profile.bundles` in the desktop profile.

DSH's own auth does **not** cover plugin routes (they sit outside `/api`). The plugin therefore
guards every route itself: a required `x-dsh-kian: 1` header, an `Origin` that is same-host
when present, JSON content type on POST, and a body cap.

## 4. Set up `kian-ext-host serve`

**Deploy the binary before the config.** The kernel is fail-closed: a `type: dsh` channel in
`kian.yaml` that the running binary does not claim refuses startup, and the reverse (binary
claims, config omits) is a startup failure too.

```bash
# on the Mac: cross-compile the server binary (existing runbook toolchain)
cd ~/git/src/github.com/flyer103/kian-ext
cargo zigbuild --release --target x86_64-unknown-linux-gnu -p kian-ext-host --bin kian-ext-host
# backup, copy, verify hash, install
ssh vultr 'sudo cp -p /opt/kian/bin/kian /opt/kian/bin/kian.prev-$(date +%Y%m%d-%H%M%S)'
scp target/x86_64-unknown-linux-gnu/release/kian-ext-host vultr:/tmp/kian-ext-host.new
ssh vultr 'sha256sum /tmp/kian-ext-host.new && sudo install -m 0755 -o root -g root /tmp/kian-ext-host.new /opt/kian/bin/kian'
```

Append the token to the environment file (root-only, never in `kian.yaml`):

```bash
echo 'KIAN_DSH_BRIDGE_TOKEN=<same 64 hex chars as ~/.config/kian/dsh-bridge.token>' | sudo tee -a /etc/kian/kian.env
sudo chmod 600 /etc/kian/kian.env
```

Add the channel and its subscription to `/srv/kian/kian.yaml` (edit **as the `kian` user**,
never with a root atomic rename — the config guard rejects ownership/mode drift):

```yaml
  channels:
    # ... existing channels ...
    dsh:
      type: dsh
      dsh:
        bridge_url: "http://127.0.0.1:7421"
        topics:
          "main": "dsh"        # conversation -> kian topic
        state_dir: "/srv/kian/.state/dsh"
        poll_timeout_ms: 25000
        request_timeout_ms: 15000
        spool_retention_days: 7

  subscriptions:
    # ... existing subscriptions ...
    - channel: dsh
      match: always
      route: router
```

`topics` is the receive allowlist: an inbound conversation missing from it is dropped with an
audit line, never routed to a fallback topic. `state_dir` must be writable by `kian`
(the adapter keeps its outbound spool there). Then:

```bash
sudo /usr/local/bin/kian-config-guard            # ownership/mode/schema gate
sudo systemctl restart kian
sudo systemctl is-active kian && curl -s http://127.0.0.1:7433/healthz
```

Preflight from the server (read-only; it never prints the token):

```bash
sudo -n bash -c 'set -a; . /etc/kian/kian.env; set +a; /opt/kian/bin/kian dsh check --config /srv/kian/kian.yaml'
```

Exit 0 requires HTTP 200 and a conversation-set match. The text report names the bridge URL,
protocol, instance, database readiness/path, the configured and bridged conversations, queue depth
and retention; the JSON form (`--json`) is the machine-readable twin. A conversation present on
one side only is a **failure**, not a warning: inbound for it would be a silent drop.

Then check the worker board on the server (it needs the `workers:` section for a live directory;
without one the route answers `503 worker_board_unconfigured`, and a kernel-only build answers
`404 worker_board_unavailable` — neither is an empty board):

```bash
curl -s --noproxy 127.0.0.1 http://127.0.0.1:7433/workers | jq '{view, workers: [.workers[] | {id, state, activity, declaration_stale}]}'
```

## 5. Verify end to end

Run these in order; each step has an observable, and §7 records the 2026-12-05 results. Use
`--noproxy '*'` on the Mac (the system proxy intercepts localhost) and `--noproxy 127.0.0.1`
on the server.

1. **Panel round trip.** Send from the panel; the Router replies into the same conversation. Check
   the server committed the admission and the delivery:
   ```bash
   sudo -n -u kian sqlite3 -readonly /srv/kian/kian.db \
     "select seq, kind from events where envelope like '%<event_id>%' order by seq"
   ```
   Expect one `input/admitted`, one `channel/delivered`, one `tool/result`.
2. **DSH closed, message queued.** Quit DSH, inject a panel message with curl, reopen DSH: the
   message and its reply appear. `GET /v1/panel/updates?since_seq=0` must show the in row and
   the out row.
   ```bash
   curl -s --noproxy '*' -X POST http://127.0.0.1:7421/v1/panel/send \
     -H "Authorization: Bearer $(cat ~/.config/kian/dsh-bridge.token)" \
     -H 'content-type: application/json' \
     -d '{"conversation":"main","text":"runbook probe: reply with exactly OK-DSH"}' | jq .
   ```
3. **Router reply survives a bridge outage.** Send a message, stop the bridge within a second, and
   watch the adapter spool:
   ```bash
   launchctl bootout gui/$(id -u)/com.kian.dsh-bridge
   sudo -n -u kian sqlite3 -readonly /srv/kian/.state/dsh/outbox.sqlite \
     'select count(*), max(attempts) from pending;'
   ```
   Then `launchctl bootstrap` the bridge again; the spool drains to 0 and the reply lands as
   one out row (same `client_id` across retries). The panel send itself fails visibly while the
   bridge is down — that is correct, not a bug.
4. **Crash safety.** With a spool row pending, `kill -9` the kian host; systemd restarts it,
   the spool survives on disk, and the replayed inbound row is absorbed by the kernel's
   `chan:dsh:<event_id>` admission key. Verify one `input/admitted` per `event_id`:
   ```bash
   sudo -n bash -c 'kill -9 $(systemctl show -p MainPID --value kian)'
   sudo -n -u kian sqlite3 -readonly /srv/kian/kian.db \
     "select kind, count(*) from events where envelope like '%<event_id>%' group by kind"
   ```
5. **Preflight failure modes.** Healthy: §4 command exits 0. Wrong token:
   ```bash
   sudo -n bash -c 'KIAN_DSH_BRIDGE_TOKEN=wrong-token /opt/kian/bin/kian dsh check --config /srv/kian/kian.yaml'
   ```
   exits 2 with `dsh bridge health failed: dsh bridge unauthorized` and prints no secret.
6. **Banner honesty.** The panel's bridge-unreachable banner shows only while the bridge is actually
   down; it clears after the SSE stream reconnects (history is re-read from the bridge, never
   fabricated).
7. **Worker badge and activity.** The status bar shows the live count (`2 workers online`) and a
   busy count when the board reports `activity: "busy"`; hover it for the per-member rows. Start a
   delegation to a worker: its row turns `busy` while the worker session is live and returns to
   `idle` after the session is released; a worker whose connection drops while its session is
   still live reads `offline` + `busy`, never `idle`. Stop the `-L 7433` forward (or the
   tunnel) and the badge turns `workers unknown` while chat keeps working — an unreachable board
   must never render as `0`.

Server-side evidence commands:

```bash
sudo journalctl -u kian -n 200 | grep -i dsh      # audit lines: gaps, spool retries, pauses
sudo -n -u kian sqlite3 -readonly /srv/kian/.state/dsh/outbox.sqlite 'select * from pending;'
curl -s --noproxy 127.0.0.1 http://127.0.0.1:7421/v1/health | jq .queue
```

## 6. Troubleshooting

| Symptom | First check |
|---|---|
| Panel shows no messages and the tab is empty | Is the bridge up (`/v1/health` on the Mac)? Is `~/.config/kian/dsh-kian.json` present, loopback, token file 0600? Plugin routes answer `503 plugin_misconfigured` with the path when not. |
| Plugin routes answer `403` | The guard: `x-dsh-kian: 1` header, same-host `Origin` when present, `application/json` on POST. A curl missing the header is refused by design. |
| `dsh check` says `unauthorized` | The server's `KIAN_DSH_BRIDGE_TOKEN` differs from the bridge token file. Compare `sha256sum`; rotate the file and restart both sides. |
| `dsh check` says `unreachable` / health fails | The SSH remote forward is down (`com.kian.dsh-tunnel` log), or the bridge is not listening on 7421. |
| Spool grows and never drains | Bridge or tunnel down, or the token was rotated. The adapter retries with backoff 2 s → 60 s and never drops the row; `n pending` is the operator signal. |
| `cursor gap` audit lines repeat | The bridge database was replaced or pruned past the cursor. The adapter adopts `next_seq` (the cursor may step back to the bridge position) and the kernel dedupes the replay; a permanently repeating gap means the bridge and adapter disagree — run `dsh check`. |
| Panel shows messages twice | Check `input/admitted` count for the `event_id` in the kian DB (kernel dedupe) and `client_id` uniqueness in the bridge timeline (outbound dedupe). Two rows with different ids is the documented crash window (contract §13.4). |
| Worker badge says `workers unknown` | `curl --noproxy '*' http://127.0.0.1:7433/workers`: is the local forward up, and does the serve answer 200? A `404` means the server binary predates the board; `503` means the deployment has no `workers:`/`endpoints:` surface. Chat is unaffected. |
| Badge shows stale counts right after a serve restart | Expected for the registry cache window: rows carry `declaration_stale: true` from the last heartbeat until the workers re-register. It clears within a heartbeat interval; a row that never clears means that worker is not reconnecting. |
| DSH was upgraded and the panel is gone | The plugin has no version gate; check the DSH plugin log for a bundle loader error and reinstall the plugin. The channel keeps working without the panel (the bridge still queues). |

## 7. L3 record (2026-12-05) and what remains

**Verified** on a real Mac + real VPS; the transport rows used curl standing in for the panel,
then the plugin was loaded into the DSH desktop profile for the panel rows:

- Panel → kian → Router reply → panel for one conversation: admission `seq 30`, delivery
  `seq 35`, receipt `dsh/<uuid>`, end to end ≈ 1.2 s including the model turn.
- A message injected while DSH was closed stayed in the bridge queue and replayed on reopen (in
  rows `seq 1` and `seq 3` in `/v1/panel/updates`).
- With the bridge stopped, the Router's reply landed in the adapter spool (`1 pending`,
  `attempts 2`) and drained to 0 within seconds of the bridge restarting; one out row, one
  `client_id`.
- `kill -9` of the kian host left the spool intact on disk (2 rows), the restart drained it, and
  the replayed inbound row produced exactly one `input/admitted` (the request was answered
  twice, the replay absorbed by the kernel dedupe) — no duplicate panel messages.
- `dsh check`: healthy exit 0 with the conversation set matching; wrong token exits 2
  `unauthorized` without printing the secret.
- A cursor-gap hot loop found during L3 (an `out` row between two `in` rows made the
  adapter's cursor look "ahead") was fixed in the bridge page semantics and the adapter's gap
  handling, redeployed, and confirmed absent from the server journal afterwards.
- Panel load on 0.2.2-rc.5: the Kian sidebar entry opens the main panel, history renders, and a
  composer round trip (a short question about worker status → bridge `in` seq 13 → Router reply
  `out` seq 14) completes in the live window.
- The right-sidebar tab registers and renders the same conversation rows next to the main panel.
- With the Mac bridge stopped, the panel showed the bridge-unreachable banner and cleared it after
  the bridge restarted; the bridge queue was empty again and no message was lost.
- The worker board answered `200` with both members on the VPS and through the Mac `-L 7433`
  forward. Right after the serve restart the same rows came from the registry cache
  (`declaration_stale: true`) and flipped to `declaration_stale: false` once the workers
  re-registered — the live-vs-cache split in the contract, observed rather than inferred.
- In a real DSH window the panel status bar showed `2 online` (matching the board), turned to
  `workers unknown` when the `-L 7433` forward was stopped while the `-R 7421` chat forward stayed
  up (conversation still rendered, composer usable), and returned to `2 online` once the forward
  was restored through the LaunchAgent.
- Across the serve restart the board stayed reachable at every second-scale sample (the restart
  takes under a second), so no all-offline badge window appeared; the observable difference was
  the `declaration_stale` flag. A badge that showed `0` there would be a bug, and none was seen.

**Remaining** (tracked in [design/CHANNEL-DSH.md](../design/CHANNEL-DSH.md) §13):

- the health-poll status fix (the status line now flips to unreachable together with the banner)
  has not been re-observed in a live window after a reload;
- SSH-tunnel recovery after macOS sleep;
- VPS disk-full handling for the spool (WAL durability across `kill -9` is verified);
- the badge hover/focus member list (only the collapsed text is proven; macOS accessibility hover
  is unavailable for this web content) and a live `draining`/`offline` transition (no draining
  worker was available during the run);
- panel rendering with thousands of rows and the typed `approve <code>` answer surface;
- the documented duplicate window if the adapter dies between the spool insert and the receipt.

## 8. Change protocol

Semantics live in [design/CHANNEL-DSH.md](../design/CHANNEL-DSH.md): a route, field or mapping change
updates that document first, the ABI fixtures and both sides in the same change, and the deploy order
stays binary then config. This file is procedure only.
