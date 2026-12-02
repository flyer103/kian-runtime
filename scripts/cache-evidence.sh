#!/usr/bin/env bash
# Reproducible evidence for kian's cache-byte-stability axiom (constraint 3 /
# the ADR-052-style cost axiom): across turns and across a process takeover,
# the model-visible request prefix stays byte-identical, and the
# provider-independent proxy (kian cache-stats) reports a full stable-prefix
# hit rate.
#
# What it runs on this machine, end to end:
#   1. builds target/debug/kian (skip with KIAN_EVIDENCE_SKIP_BUILD=1);
#   2. starts a local OpenAI-compatible mock provider that logs every raw
#      chat-completions request body (delays request #1 so a second turn can be
#      queued, and holds request #2 so the server can be killed mid-turn);
#   3. writes a throwaway kian.yaml (sqlite storage, mock provider, no tools,
#      short drain lease TTL so takeover detection is observable);
#   4. drives turn 1 and turn 2 through POST /rpc (create_session, submit);
#   5. kill -9's kian serve while turn 2's provider request is in flight;
#   6. restarts kian serve on the same sqlite under a different drain holder
#      id, queues turn 3, and lets the recovery sweep take the session over
#      once the dead process's lease expires (new claim epoch);
#   7. reports request-body sha256s, message-prefix stability, the claim
#      epochs, and the cache-stats JSON.
#
# The only session ever created is the measured one (readiness probes use GET
# /metrics, never create_session). Everything runs on 127.0.0.1; the macOS
# system proxy is bypassed explicitly (AGENTS.md gotcha).
#
# Exit codes: 0 = scenario ran and the proxy reports a fully stable prefix;
# nonzero = a check failed (the temp dir is kept for inspection).
set -euo pipefail

export NO_PROXY="127.0.0.1,localhost"
export no_proxy="127.0.0.1,localhost"

REPO_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$REPO_ROOT"
BIN="target/debug/kian"
KEEP=""
if [ -n "$(printenv KIAN_EVIDENCE_KEEP 2>/dev/null || true)" ]; then
    KEEP="$(printenv KIAN_EVIDENCE_KEEP)"
else
    KEEP=0
fi

say() { printf '%s\n' "$*" >&2; }

WORK="$(mktemp -d)"
MOCK_PID=""
SERVE_PID=""

cleanup() {
    local rc=$?
    trap - EXIT INT TERM
    if [ -n "$SERVE_PID" ] && kill -0 "$SERVE_PID" 2>/dev/null; then
        kill -9 "$SERVE_PID" 2>/dev/null || true
        wait "$SERVE_PID" 2>/dev/null || true
    fi
    if [ -n "$MOCK_PID" ] && kill -0 "$MOCK_PID" 2>/dev/null; then
        kill -9 "$MOCK_PID" 2>/dev/null || true
        wait "$MOCK_PID" 2>/dev/null || true
    fi
    if [ "$rc" -eq 0 ] && [ "$KEEP" != "1" ]; then
        rm -rf "$WORK"
    else
        say "evidence artifacts kept at: $WORK"
        say "  serve logs:    $WORK/serve-1.log, $WORK/serve-2.log"
        say "  mock log:      $WORK/mock.log"
        say "  raw requests:  $WORK/requests/"
        say "  kian.yaml:     $WORK/kian.yaml"
    fi
    exit "$rc"
}
trap cleanup EXIT INT TERM

now_ms() { python3 -c 'import time; print(int(time.time() * 1000))'; }

pick_port() {
    python3 - <<'PY'
import socket
s = socket.socket()
s.bind(("127.0.0.1", 0))
print(s.getsockname()[1])
s.close()
PY
}

http_ok() {
    local code
    code="$(curl -s -o /dev/null -w '%{http_code}' --noproxy '*' --max-time 1 "$1" 2>/dev/null || true)"
    [ "$code" = "200" ]
}

wait_http() { # url tries
    local url="$1" tries="$2" i
    for ((i = 0; i < tries; i++)); do
        http_ok "$url" && return 0
        sleep 0.1
    done
    return 1
}

wait_request_count() { # n tries
    local want="$1" tries="$2" i got
    for ((i = 0; i < tries; i++)); do
        got=0
        if [ -f "$WORK/requests/requests.log" ]; then
            got="$(wc -l < "$WORK/requests/requests.log" | tr -d ' ')"
        fi
        [ "$got" -ge "$want" ] && return 0
        sleep 0.05
    done
    return 1
}

rpc() { # json payload
    curl -sS --noproxy '*' --max-time 30 -H 'content-type: application/json' \
        --data "$1" "http://127.0.0.1:$SERVE_PORT/rpc"
}

rpc_field() { # one JSON field of the result object
    python3 -c 'import json,sys
r = json.load(sys.stdin)
if "error" in r:
    sys.exit("rpc error: %s" % (r["error"],))
print(r["result"][sys.argv[1]])' "$1"
}

submit() { # content idempotency_key
    local content="$1" key="$2"
    rpc "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"submit\",\"params\":{\"session\":\"$SID\",\"content\":\"$content\",\"idempotency_key\":\"$key\"}}" \
        | rpc_field deduplicated
}

session_state() {
    rpc "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"projection\",\"params\":{\"session\":\"$SID\"}}" \
        | rpc_field state
}

wait_state() { # state tries
    local want="$1" tries="$2" i got
    for ((i = 0; i < tries; i++)); do
        got="$(session_state 2>/dev/null || true)"
        [ "$got" = "$want" ] && return 0
        sleep 0.05
    done
    say "timed out waiting for session state '$want' (last: '$got')"
    return 1
}

# --- 1. build -------------------------------------------------------------
SKIP_BUILD=0
if [ -n "$(printenv KIAN_EVIDENCE_SKIP_BUILD 2>/dev/null || true)" ] \
    && [ "$(printenv KIAN_EVIDENCE_SKIP_BUILD)" = "1" ]; then
    SKIP_BUILD=1
fi
if [ "$SKIP_BUILD" = "0" ]; then
    say "==> cargo build -p kian-bin -q"
    cargo build -p kian-bin -q
fi
if [ ! -x "$BIN" ]; then
    say "missing $BIN (run: cargo build -p kian-bin)"
    exit 2
fi

GIT_REV="$(git rev-parse --short HEAD 2>/dev/null || echo unknown)"
BIN_SHA="$(python3 -c 'import hashlib,sys; print(hashlib.sha256(open(sys.argv[1],"rb").read()).hexdigest()[:16])' "$BIN")"

# --- 2. mock provider -----------------------------------------------------
mkdir -p "$WORK/requests" "$WORK/toolroot"
cat > "$WORK/mock_provider.py" <<'PY'
import json
import os
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

REQ_DIR = sys.argv[1]
PORT = int(sys.argv[2])
HOLD_SECONDS = float(sys.argv[3]) if len(sys.argv) > 3 else 60.0

LOCK = threading.Lock()
COUNT = [0]


def sse_body(text):
    frames = [
        {"id": "chatcmpl-mock", "object": "chat.completion.chunk", "created": 0,
         "model": "mock-model",
         "choices": [{"index": 0, "delta": {"role": "assistant", "content": text},
                      "finish_reason": None}]},
        {"id": "chatcmpl-mock", "object": "chat.completion.chunk", "created": 0,
         "model": "mock-model",
         "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}]},
        {"id": "chatcmpl-mock", "object": "chat.completion.chunk", "created": 0,
         "model": "mock-model",
         "choices": [],
         "usage": {"prompt_tokens": 8, "completion_tokens": 1, "total_tokens": 9}},
    ]
    out = b"".join(
        b"data: " + json.dumps(f, separators=(",", ":")).encode() + b"\n\n"
        for f in frames
    )
    return out + b"data: [DONE]\n\n"


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def do_GET(self):
        if self.path in ("/health", "/"):
            body = b'{"ok":true}'
            self.send_response(200)
            self.send_header("content-type", "application/json")
            self.send_header("content-length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        else:
            self.send_response(404)
            self.send_header("content-length", "0")
            self.end_headers()

    def do_POST(self):
        n = int(self.headers.get("content-length") or 0)
        raw = self.rfile.read(n) if n else b""
        with LOCK:
            COUNT[0] += 1
            idx = COUNT[0]
        # Log before answering: the raw bytes are what a provider would see.
        with open(os.path.join(REQ_DIR, "req-%04d.json" % idx), "wb") as f:
            f.write(raw)
        with open(os.path.join(REQ_DIR, "requests.log"), "a") as f:
            f.write("%d\t%s\t%d\n" % (idx, self.path, len(raw)))
            f.flush()
            os.fsync(f.fileno())
        # Deterministic fault injection, keyed by request number:
        #   #1 delayed -> the driver can queue turn 2 while turn 1 is in flight;
        #   #2 held    -> the driver kills kian serve mid-provider-turn;
        #   #3+ normal -> the post-restart takeover turn gets a normal answer.
        if idx == 1:
            time.sleep(1.2)
        elif idx == 2:
            deadline = time.time() + HOLD_SECONDS
            while time.time() < deadline:
                if os.path.exists(os.path.join(REQ_DIR, "..", "release")):
                    break
                time.sleep(0.05)
        body = sse_body("ack")
        try:
            self.send_response(200)
            self.send_header("content-type", "text/event-stream")
            self.send_header("cache-control", "no-cache")
            self.send_header("content-length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError):
            pass


if __name__ == "__main__":
    ThreadingHTTPServer(("127.0.0.1", PORT), Handler).serve_forever()
PY

MOCK_PORT="$(pick_port)"
SERVE_PORT="$(pick_port)"
while [ "$SERVE_PORT" = "$MOCK_PORT" ]; do SERVE_PORT="$(pick_port)"; done

python3 "$WORK/mock_provider.py" "$WORK/requests" "$MOCK_PORT" 60 \
    >"$WORK/mock.log" 2>&1 &
MOCK_PID=$!
if ! wait_http "http://127.0.0.1:$MOCK_PORT/health" 100; then
    say "mock provider did not become ready; see $WORK/mock.log"
    exit 2
fi

# --- 3. config ------------------------------------------------------------
export KIAN_CACHE_EVIDENCE_KEY="cache-evidence-test-key"
LEASE_TTL_MS=2500
HEARTBEAT_MS=300
HOLDER_1="cache-evidence-1"
HOLDER_2="cache-evidence-recovered"

write_config() { # holder
    cat > "$WORK/kian.yaml" <<YAML
listen: "127.0.0.1:$SERVE_PORT"
storage:
  sqlite: "$WORK/kian.sqlite"
agent:
  id: cache-evidence-agent
  model_slots:
    main:
      provider: mock
      model: mock-model
  tools: []
providers:
  mock:
    base_url: "http://127.0.0.1:$MOCK_PORT/v1"
    api_key_env: KIAN_CACHE_EVIDENCE_KEY
drain:
  holder: "$1"
  max_iterations: 8
  lease_ttl_ms: $LEASE_TTL_MS
  heartbeat_interval_ms: $HEARTBEAT_MS
tools:
  root: "$WORK/toolroot"
  exec_timeout_ms: 30000
recovery:
  budget:
    tokens: 16
    wall_clock_ms: 300000
    retry_cost_tokens: 1
  rules:
    - class: unknown
      action: fail
YAML
}
write_config "$HOLDER_1"

start_serve() { # logfile
    "$BIN" serve --config "$WORK/kian.yaml" >"$1" 2>&1 &
    SERVE_PID=$!
    if ! wait_http "http://127.0.0.1:$SERVE_PORT/metrics" 300; then
        say "kian serve did not become ready; see $1"
        exit 2
    fi
}

# --- 4. turns 1 + 2, then kill mid-turn ----------------------------------
say "==> starting kian serve (build 1)"
start_serve "$WORK/serve-1.log"

SID="$(
    rpc '{"jsonrpc":"2.0","id":1,"method":"create_session","params":{}}' | rpc_field session
)"
say "==> session $SID"
[ -n "$SID" ] || { say "create_session returned no session"; exit 2; }

submit "turn 1: reply with one word" "turn-1" >/dev/null
submit "turn 2: reply with one word" "turn-2" >/dev/null

if ! wait_request_count 2 600; then
    say "provider never received request #2"
    exit 1
fi
KILL_MS="$(now_ms)"
say "==> kill -9 kian serve (pid $SERVE_PID) while provider request #2 is in flight"
kill -9 "$SERVE_PID"
wait "$SERVE_PID" 2>/dev/null || true
SERVE_PID=""

# --- 5. restart on the same sqlite, queue turn 3 (the takeover turn) -----
# Boot 2 uses a DIFFERENT drain holder id: the queued turn's wake cannot claim
# while the dead process's lease is still fresh (ADR-009 rejects a different
# holder), so the session is taken over only after that lease expires, by the
# recovery sweep -- the same path a replica takes over a crashed peer.
write_config "$HOLDER_2"
say "==> restarting kian serve on the same sqlite as holder $HOLDER_2"
start_serve "$WORK/serve-2.log"
READY_MS="$(now_ms)"
submit "turn 3: reply with one word" "turn-3" >/dev/null
SUBMIT3_MS="$(now_ms)"

# The recovery sweep wakes the session once its old lease expires; the
# takeover claim re-drives it, consumes turn 3 and settles.
if ! wait_state completed 1200; then
    say "session did not settle after takeover"
    exit 1
fi
ENDED_MS="$(now_ms)"
wait_request_count 3 600 || true

# --- 6. report ------------------------------------------------------------
python3 - "$WORK" "$SID" "$SERVE_PORT" "$MOCK_PORT" "$GIT_REV" "$BIN_SHA" \
    "$KILL_MS" "$READY_MS" "$SUBMIT3_MS" "$ENDED_MS" \
    "$LEASE_TTL_MS" "$HEARTBEAT_MS" "$HOLDER_1" "$HOLDER_2" <<'PY'
import glob
import hashlib
import json
import os
import sqlite3
import sys

(work, sid, serve_port, mock_port, git_rev, bin_sha,
 kill_ms, ready_ms, submit3_ms, ended_ms,
 lease_ttl_ms, heartbeat_ms, holder_1, holder_2) = sys.argv[1:]
kill_ms, ready_ms, submit3_ms, ended_ms = (
    int(kill_ms), int(ready_ms), int(submit3_ms), int(ended_ms))
lease_ttl_ms, heartbeat_ms = int(lease_ttl_ms), int(heartbeat_ms)


def sha(b):
    return hashlib.sha256(b).hexdigest()


def canon(msg):
    # the frozen per-message form kian compares: compact, lexicographic keys
    return json.dumps(msg, separators=(",", ":"), sort_keys=True).encode()


requests = []
for path in sorted(glob.glob(os.path.join(work, "requests", "req-*.json"))):
    raw = open(path, "rb").read()
    body = json.loads(raw)
    msgs = body.get("messages") or []
    requests.append({"path": path, "raw": raw, "msgs": msgs,
                     "mtime_ms": int(os.path.getmtime(path) * 1000)})

print("")
print("================ cache-byte stability evidence ================")
print("repo commit      %s" % git_rev)
print("kian binary      target/debug/kian sha256:%s" % bin_sha)
print("mock provider    127.0.0.1:%s (OpenAI-compatible, logs raw bodies)" % mock_port)
print("kian serve       127.0.0.1:%s -> sqlite %s (one file, two processes)" % (
    serve_port, os.path.join(work, "kian.sqlite")))
print("session          %s" % sid)
print("drain holder     %s (boot 1) -> %s (boot 2, deliberately a different id)" % (
    holder_1, holder_2))
print("drain recovery   lease_ttl_ms=%d heartbeat_interval_ms=%d -> bound %d ms" % (
    lease_ttl_ms, heartbeat_ms, lease_ttl_ms + heartbeat_ms))
print("turns driven     3: turn 1 completed; turn 2 killed mid-provider-turn;")
print("                 turn 3 queued after restart = the takeover turn")
print("kill -9 at       +0 ms (provider request #2 in flight)")
print("serve restarted  +%d ms" % (ready_ms - kill_ms))
print("turn 3 queued    +%d ms" % (submit3_ms - kill_ms))
print("session settled  +%d ms (after takeover re-drive)" % (ended_ms - kill_ms))
print("")
print("request bodies seen by the provider (messages = model-visible prefix):")
print("%-4s %-6s %-18s %s" % ("#", "msgs", "body sha256", "message sha256s (canonical bytes)"))
hashes = []
for i, req in enumerate(requests, 1):
    mh = [sha(canon(m)) for m in req["msgs"]]
    hashes.append(mh)
    print("#%-3d %-6d %-18s %s" % (
        i, len(req["msgs"]), sha(req["raw"])[:16],
        " ".join("m%d=%s" % (j + 1, h[:10]) for j, h in enumerate(mh))))

print("")
print("message-prefix stability (request N+1 must extend request N):")
stable = 0
compared = 0
for i in range(1, len(hashes)):
    prev, nxt = hashes[i - 1], hashes[i]
    compared += 1
    ok = len(prev) <= len(nxt) and all(a == b for a, b in zip(prev, nxt))
    stable += 1 if ok else 0
    print("  request #%d -> #%d  %s  (%d/%d shared messages)" % (
        i, i + 1, "PREFIX-STABLE" if ok else "PREFIX-CHANGED",
        sum(1 for a, b in zip(prev, nxt) if a == b), len(prev)))
print("  stable pairs              %d/%d" % (stable, compared))

print("")
print("process takeover evidence (drain/claimed epochs from the event log):")
conn = sqlite3.connect(os.path.join(work, "kian.sqlite"))
claims = conn.execute(
    "select seq, epoch, ts from events where session=? and kind='drain/claimed' order by seq",
    (sid,)).fetchall()
ended = conn.execute(
    "select kind from events where session=? order by seq desc limit 1", (sid,)).fetchone()
claim_epochs = [c[1] for c in claims]
for seq, epoch, ts in claims:
    delta = int(ts) - kill_ms
    if delta < 0:
        when = "%d ms before kill (process 1)" % (-delta)
    else:
        when = "+%d ms after kill (process 2, post-restart)" % delta
    print("  claim epoch=%d  seq=%-3d  %s" % (epoch, seq, when))
print("  claims: %d epoch(s) %s -> %s" % (
    len(claim_epochs), claim_epochs,
    "a new process re-claimed and re-drove the session" if len(claim_epochs) >= 2 else
    "ONLY ONE CLAIM - no takeover observed"))
print("  last event: %s" % (ended[0] if ended else "none"))
if len(requests) >= 3:
    print("  request #3 arrived +%d ms after the restart (from the new process)" % (
        requests[2]["mtime_ms"] - ready_ms))
print("")
if len(requests) != 3 or compared != 2 or stable != compared or len(claim_epochs) < 2:
    print("RESULT: FAIL - scenario did not produce the expected 3 requests / 2 stable pairs / 2 claims")
    sys.exit(3)
PY

# --- 7. the provider-independent proxy ------------------------------------
say "==> kian cache-stats --config <temp>/kian.yaml --json"
CACHE_STATS_JSON="$("$BIN" cache-stats --config "$WORK/kian.yaml" --json)"
printf 'kian cache-stats --json:\n%s\n\n' "$CACHE_STATS_JSON"
CACHE_STATS_HUMAN="$("$BIN" cache-stats --config "$WORK/kian.yaml")"
printf 'kian cache-stats (human):\n%s\n' "$CACHE_STATS_HUMAN"

python3 - "$CACHE_STATS_JSON" <<'PY'
import json
import sys

r = json.loads(sys.argv[1])
rate = "n/a"
if r["compared_pairs"]:
    rate = "%.3f" % (r["prefix_stable_pairs"] / r["compared_pairs"])
ok = (
    r["sessions"] == 1
    and r["requests"] == 3
    and r["compared_pairs"] == 2
    and r["prefix_stable_pairs"] == 2
    and r["compacts"] == 0
    and not r["invalidation_causes"]
    and r["parse_errors"] == 0
)
print("proxy summary: requests=%d compared_pairs=%d prefix_stable_pairs=%d "
      "hit_rate=%s compacts=%d invalidation_causes=%s parse_errors=%d" % (
          r["requests"], r["compared_pairs"], r["prefix_stable_pairs"], rate,
          r["compacts"], json.dumps(r["invalidation_causes"]), r["parse_errors"]))
print("RESULT: %s - provider-independent stable-prefix hit rate is %s "
      "(no provider-side cache claim is made)" % (
          "PASS" if ok else "FAIL", rate if ok else "not full"))
sys.exit(0 if ok else 3)
PY
