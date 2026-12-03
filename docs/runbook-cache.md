# Runbook — cache-byte stability evidence

What this runbook reproduces: the provider-independent evidence for kian's cache-byte-stability
axiom (AGENTS.md constraint 3). Across ordinary turns, and across a process takeover (kill -9,
restart on the same sqlite), the model-visible request prefix must stay byte-identical, and
`kian cache-stats` must report a full stable-prefix hit rate. Semantics are owned by
[DESIGN §3.2](../design/DESIGN.md) (the frozen model-context projection), the
[cache_metrics](../crates/kian-cli/src/cache_metrics.rs) projection docs, and
[ADR-053](../design/decisions/ADR-053-economics-cost-projection.md); this runbook is operational
only. The driver is [scripts/cache-evidence.sh](../scripts/cache-evidence.sh) — one self-contained
file; it writes nothing to the repository.

## What the proxy measures — and what it does not

Measures, purely from the durable event stream:

- **Per request:** the persisted `step/request` audit body (persist-what-you-send, constraint 2).
  Each message is reduced to its canonical byte form (compact JSON, lexicographic keys — the frozen
  form of DESIGN §3.2), and request N+1 is prefix-stable iff every message of N serializes to
  identical bytes at the same position in N+1. Message-by-message comparison is what makes
  "N+1 = N plus appended turns" visible; a raw array-byte prefix would be defeated by the closing
  `]`.
- **Per session:** `requests`, `compared_pairs` (requests − 1), `prefix_stable_pairs`, `compacts`,
  `invalidation_causes` (only `compact` or `unexpected_prefix_change`), `parse_errors`. The
  hit-rate proxy is `prefix_stable_pairs / compared_pairs`; `kian cache-stats` renders it in the
  human form only, the `--json` form carries the numerator and denominator.

Does **not** measure:

- **Any provider-side prefix-cache hit rate, cached-token billing, cost or latency.** The local
  mock provider never caches anything and nothing here talks to a real provider. ADR-053 states it
  directly: `kian cache-stats` is "a byte-prefix *proxy*, not a provider hit count: it proves
  stability, not the billed number". Provider cache-hit tokens are a different projection
  (`kian usage-stats` / `kian cost` over `turn/end.usage`), not exercised here.
- **Compaction.** The run has `compacts=0` by construction. A `compact` event would be the one
  allowed prefix break and would be counted under the `compact` cause (constraint 3).
- **Tools, memory, media, multiple sessions, concurrency.** The config mounts `tools: []`, creates
  exactly one session, and runs two sequential processes on one sqlite file; no `slot/fallback`
  fires. A `slot/fallback` model switch would change `body.model` but not the message prefix — the
  byte proxy cannot see that provider-side miss by design.
- **Whole-body identity across turns.** The full request body hash necessarily changes per turn
  because the body grows; stability is defined on the message prefix, not on the body digest.

## Prerequisites

macOS or Linux with `bash`, `python3` (stdlib only), `curl`, and a Rust toolchain. No network
beyond loopback; the script exports `NO_PROXY` / `no_proxy` = `127.0.0.1,localhost` because the
macOS system proxy intercepts localhost (AGENTS.md environment gotcha). The script builds
`kian-bin` itself when needed.

## Reproduce

```bash
cd /Users/yifeizhang/git/src/github.com/flyer103/kian-runtime
./scripts/cache-evidence.sh
```

Overrides:

```bash
KIAN_EVIDENCE_SKIP_BUILD=1 ./scripts/cache-evidence.sh   # reuse target/debug/kian
KIAN_EVIDENCE_KEEP=1       ./scripts/cache-evidence.sh   # keep the temp dir (raw bodies, logs, sqlite)
```

Exit `0` means the scenario produced the expected three requests, two compared pairs (both stable),
two claim epochs, and a full proxy hit rate. Any other exit means a check failed: the temp dir is
kept and its path printed for inspection. On success the temp dir is removed unless
`KIAN_EVIDENCE_KEEP=1`.

## What the script drives

1. Two ephemeral loopback ports. A mock OpenAI-compatible provider (`POST
   /v1/chat/completions`, SSE) logs each **raw request body** to `requests/req-NNNN.json` before it
   answers with the deterministic reply `ack` and a `usage` object.
2. A generated `kian.yaml`: sqlite storage, the mock provider, agent `tools: []`, drain
   `lease_ttl_ms: 2500`, `heartbeat_interval_ms: 300`, `holder: cache-evidence-1`.
3. Turn 1 is submitted, then turn 2 while turn 1's provider response is deliberately delayed 1.2 s
   (both inputs are admitted before turn 2's request is built). Provider request #2 is logged and
   then held.
4. `kill -9` on `kian serve` while provider request #2 is in flight — no shutdown path, no end
   write, no lease release.
5. The config is rewritten with a **different** drain holder (`cache-evidence-recovered`) and
   `kian serve` restarts on the same sqlite; turn 3 is queued immediately. The queued turn's wake
   is refused while the dead process's lease is still fresh (ADR-009 rejects a different holder),
   so the session is taken over only when that lease expires, by the recovery sweep — bound
   `lease_ttl_ms + heartbeat_interval_ms = 2800 ms`. The takeover claim issues a new epoch,
   re-drives the stream, consumes turn 3 and settles.
6. The report is derived from the raw request bodies plus the event log, then
   `kian cache-stats --config <temp>/kian.yaml --json` (and the human render) is run on the same
   sqlite.

## Abridged real output

Recorded on this machine (macOS arm64, repository commit `52fe9f0`, `target/debug/kian`
sha256:`6f1210e8ccf12728`); ports, session id, timings and the temp-dir path vary per run. The
output below is from a run that followed another passing run of the same script, with
`KIAN_EVIDENCE_KEEP=1`.

```text
==> starting kian serve (build 1)
==> session 6c1c223f-9429-400e-81fc-af0be62a9d9b
==> kill -9 kian serve (pid 89770) while provider request #2 is in flight
==> restarting kian serve on the same sqlite as holder cache-evidence-recovered

================ cache-byte stability evidence ================
repo commit      52fe9f0
kian binary      target/debug/kian sha256:6f1210e8ccf12728
mock provider    127.0.0.1:57228 (OpenAI-compatible, logs raw bodies)
kian serve       127.0.0.1:57229 -> sqlite /var/folders/.../kian.sqlite (one file, two processes)
session          6c1c223f-9429-400e-81fc-af0be62a9d9b
drain holder     cache-evidence-1 (boot 1) -> cache-evidence-recovered (boot 2, deliberately a different id)
drain recovery   lease_ttl_ms=2500 heartbeat_interval_ms=300 -> bound 2800 ms
turns driven     3: turn 1 completed; turn 2 killed mid-provider-turn;
                 turn 3 queued after restart = the takeover turn
kill -9 at       +0 ms (provider request #2 in flight)
serve restarted  +155 ms
turn 3 queued    +196 ms
session settled  +2786 ms (after takeover re-drive)

request bodies seen by the provider (messages = model-visible prefix):
#    msgs   body sha256        message sha256s (canonical bytes)
#1   1      ae7c20927965238e   m1=fe2ac70943
#2   3      3111f15a14f7ad88   m1=fe2ac70943 m2=2af66d1b0b m3=486a06af54
#3   4      432af5c9cbe170ef   m1=fe2ac70943 m2=2af66d1b0b m3=486a06af54 m4=7b55a3d8e0

message-prefix stability (request N+1 must extend request N):
  request #1 -> #2  PREFIX-STABLE  (1/1 shared messages)
  request #2 -> #3  PREFIX-STABLE  (3/3 shared messages)
  stable pairs              2/2

process takeover evidence (drain/claimed epochs from the event log):
  claim epoch=1  seq=2    1257 ms before kill (process 1)
  claim epoch=2  seq=12   +2720 ms after kill (process 2, post-restart)
  claims: 2 epoch(s) [1, 2] -> a new process re-claimed and re-drove the session
  last event: session/ended
  request #3 arrived +2568 ms after the restart (from the new process)

==> kian cache-stats --config <temp>/kian.yaml --json
kian cache-stats --json:
{
  "sessions": 1,
  "requests": 3,
  "compared_pairs": 2,
  "prefix_stable_pairs": 2,
  "compacts": 0,
  "invalidation_causes": {},
  "parse_errors": 0
}

kian cache-stats (human):
sessions                1
requests                3
compared pairs          2
prefix-stable pairs     2 (hit rate 1.000)
compacts                0
invalidation causes     (none)
parse errors            0
proxy summary: requests=3 compared_pairs=2 prefix_stable_pairs=2 hit_rate=1.000 compacts=0 invalidation_causes={} parse_errors=0
RESULT: PASS - provider-independent stable-prefix hit rate is 1.000 (no provider-side cache claim is made)
```

## How to read it

- **The request table is the raw evidence.** `msgs` is the number of messages in the body the
  provider received; `body sha256` digests the whole body (it changes between turns because the
  body grows — that is not a stability claim); the `mN=` entries are per-message canonical hashes,
  so the same `m1`/`m2`/`m3` across rows is the byte-identical prefix.
- **`stable pairs 2/2`** compares pair #1→#2 (ordinary turn boundary) and pair #2→#3 (across the
  takeover). `kian cache-stats` derives the same two pairs from the persisted `step/request`
  audit copies, so the proxy number is a projection of the stream, not of this script's logs.
  `hit rate 1.000` is `prefix_stable_pairs / compared_pairs`.
- **Which turn is the takeover.** Turn 3, provider request #3, queued after the restart. The claim
  lines identify it structurally: epoch 1 is the pre-kill process (held briefly before the kill),
  epoch 2 is the post-restart process holding the new holder id, taken **+2720 ms after the kill**
  — after the 2500 ms lease TTL and inside the printed 2800 ms bound. Request #3 arrived after the
  restart. Request #2 is the interrupted one: it was sent and the process was killed before an
  answer was recorded, so no assistant message follows turn 2 in the stream.
- **Why request #3 does not replay request #2.** The killed drain had already consumed turn 2's
  input row, so the takeover re-drive takes the next eligible input (turn 3) and sends the
  committed history `[turn 1, ack, turn 2, turn 3]`. The first three messages are request #2's
  message list unchanged — no history was rewritten, reordered or reformatted — and the takeover
  turn's own input is the only appended message. That is the cost axiom: the crash cost no prefix
  bytes, only the interrupted generation.
- **`compacts 0` and empty `invalidation_causes`** mean no compression happened and no unexplained
  prefix change was observed. `unexpected_prefix_change` must stay zero (constraint 3): a nonzero
  value is a bug, not a cache miss to explain. `parse_errors 0` means every audit body parsed.
- **Same-holder restart is a different admission path.** Restarting with the default holder id
  (`kian-serve`) makes ADR-009 admit the new process's claim on the still-fresh lease immediately —
  measured in a variant run at +158 ms after the kill — which is still a takeover claim (epoch
  bumped, stream re-driven) but does not wait for lease expiry. This runbook deliberately uses a
  different holder id so the evidence exercises the lease-expiry recovery path an operator or a
  replica takes over a crashed peer.

## Honest limits

- **No provider-side cache claim.** The evidence proves the request prefix is byte-stable, which is
  the provider-independent precondition for a prefix cache. It cannot prove what a real provider
  bills; the mock provider does not cache. Provider cache-hit accounting needs `turn/end.usage`
  from a real provider (separate projection, not this run).
- **Single-machine takeover.** Two sequential processes, one sqlite file, one kill. Safety under a
  live old owner (epoch fencing, no split brain) is the postgres multi-replica evidence in
  [runbook-postgres.md](runbook-postgres.md), not this run.
- **Not exercised here:** compaction, tool calls and tool schemas, memory injection, retries and
  slot fallback, media, multiple sessions, concurrent replicas.
- **Timings vary.** Recovery is deadline-polled, never sleep-raced; the printed kill→restart→claim
  millisecond gaps differ under load, but the ordering facts (request #3 after the restart, claim
  epoch 2 after the kill and after the lease TTL) are asserted — the script exits nonzero if they
  do not hold.
- **CLI surface.** `kian cache-stats` takes `[--config <path>] [--session <uuid>] [--json]` and
  reads the sqlite path from the config (`storage.sqlite`); there is no `--db` flag. The JSON form
  has no hit-rate field — the human render prints `prefix-stable pairs 2 (hit rate 1.000)`.

## Artifacts and troubleshooting

On failure (or with `KIAN_EVIDENCE_KEEP=1`) the temp dir is kept and printed:

- `serve-1.log`, `serve-2.log` — the two `kian serve` processes (quiet at default log level);
- `mock.log` — the mock provider;
- `requests/req-NNNN.json` — the exact request bodies the provider received (in order);
  `requests/requests.log` — one tab-separated line per received request;
- `kian.yaml` — the generated config (the second boot's holder id appears in the claim payloads);
- `kian.sqlite` — the event log; `select seq, epoch, kind from events` shows the claim epochs and
  the turn boundaries.

A clean rerun needs nothing but the command above: ports are ephemeral, the sqlite is fresh per
run, and the previous run's temp dir is gone.
