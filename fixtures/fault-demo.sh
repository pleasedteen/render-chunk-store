#!/usr/bin/env bash
#
# Fault fixture walkthrough: interrupt a GC sweep with a real SIGKILL and
# re-trigger GC after restart to finish the remaining cleanup.
#
#   bash fixtures/fault-demo.sh
#
# Requires Node >= 22 (no npm install) and curl. It creates a private temp
# data directory, seeds demo + garbage data, starts the server with
# FAULT_GC_CRASH_AFTER=3, observes the hard kill, restarts and runs GC again.
set -u

cd "$(dirname "$0")/.." || exit 2
ROOT="$(pwd)"
DATA="$(mktemp -d /tmp/objstore-fault-demo.XXXXXX)"
SERVER_LOG="$DATA/server.log"
CLEANUP=0

cleanup() {
  if [ "$CLEANUP" = "1" ]; then return; fi
  CLEANUP=1
  if [ -n "${SERVER_PID:-}" ] && kill -0 "$SERVER_PID" 2>/dev/null; then
    kill -TERM "$SERVER_PID" 2>/dev/null || true
    sleep 1
    kill -KILL "$SERVER_PID" 2>/dev/null || true
  fi
  rm -rf "$DATA"
}
trap cleanup EXIT

echo "== fault demo: data dir $DATA"
NODE_NO_WARNINGS=1 node fixtures/seed-demo.ts "$DATA" >/dev/null 2>&1
NODE_NO_WARNINGS=1 node fixtures/make-garbage.ts "$DATA" 8 16 >/dev/null 2>&1

count_digest_files() {
  # Count only content-addressed digest files (not the tmp/ directory).
  find "$DATA/segments" -maxdepth 1 -type f -regextype posix-extended \
    -regex '.*/[0-9a-f]{64}' 2>/dev/null | wc -l | tr -d ' '
}

start_server() {
  local extra_env="$1"
  # shellcheck disable=SC2086
  env NODE_NO_WARNINGS=1 DATA_DIR="$DATA" HOST=127.0.0.1 PORT=0 $extra_env \
    node "$ROOT/src/index.ts" >"$SERVER_LOG" 2>&1 &
  SERVER_PID=$!
  for _ in $(seq 1 100); do
    if grep -q STORAGE_READY "$SERVER_LOG" 2>/dev/null; then
      BASE="$(sed -n 's#.*STORAGE_READY url=http://[^:]*:\([0-9]*\).*#\1#p' "$SERVER_LOG" | head -1)"
      BASE="http://127.0.0.1:${BASE}"
      return 0
    fi
    if ! kill -0 "$SERVER_PID" 2>/dev/null; then
      echo "server exited early; log:"; cat "$SERVER_LOG"; return 1
    fi
    sleep 0.1
  done
  echo "server did not become ready; log:"; cat "$SERVER_LOG"; return 1
}

wait_server_dead() {
  for _ in $(seq 1 100); do
    if ! kill -0 "$SERVER_PID" 2>/dev/null; then return 0; fi
    sleep 0.1
  done
  echo "fault server did not die"; return 1
}

echo "== digest files before GC: $(count_digest_files)"

echo "== start fault server (FAULT_GC_CRASH_AFTER=3)"
start_server "FAULT_GC_CRASH_AFTER=3" || exit 1
echo "   base: $BASE"

echo "== POST /gc (the server is SIGKILLed after 3 deletions)"
set +e
curl -sS -m 10 -X POST "$BASE/gc" -w '\n   curl exit/http: %{http_code} (connection expected to reset)\n' 2>&1 | sed 's/^/   /'
CURL_RC=${PIPESTATUS[0]}
set -e
echo "   curl rc=$CURL_RC (non-zero/reset is expected from the injected kill)"

wait_server_dead || exit 1
echo "   fault server pid $SERVER_PID is dead (SIGKILL)"
echo "== digest files after interrupted GC: $(count_digest_files) (expect 3 fewer)"

echo "== restart normal server on the same data directory"
start_server "" || exit 1
echo "   base: $BASE"

echo "== re-trigger GC: completes the remaining cleanup"
curl -sS -X POST "$BASE/gc" | node -e 'let s="";process.stdin.on("data",d=>s+=d).on("end",()=>{const j=JSON.parse(s);console.log("   removedCount="+j.removedCount+" freedBytes="+j.freedBytes+" durationMs="+j.durationMs);})'
echo "== digest files after resumed GC: $(count_digest_files) (only referenced segments remain)"

echo "== GET /stats"
curl -sS "$BASE/stats" | node -e 'let s="";process.stdin.on("data",d=>s+=d).on("end",()=>{const j=JSON.parse(s);console.log(JSON.stringify(j.stats,null,2).split("\n").map(l=>"   "+l).join("\n"));})'

echo "== fault demo completed successfully"
