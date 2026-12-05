#!/usr/bin/env bash
# Usage: benchmarks/run-k6.sh <smoke|load|stress|soak|peak>
# Builds and starts ping, waits for health, runs k6, stops it, and writes
# summary.json and stdout to benchmarks/results/.
set -euo pipefail

SCENARIO="${1:-smoke}"
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
RESULTS="$ROOT/benchmarks/results"
PORT="${PING_PORT:-18080}"
BASE_URL="http://localhost:$PORT"
mkdir -p "$RESULTS"

log() { printf '\033[36m▸ %s\033[0m\n' "$*"; }

command -v k6 >/dev/null || { echo "k6 not found — install via mise: just setup-perf (pinned in mise.perf.toml)" >&2; exit 1; }

ADMIN_PORT=$((PORT + 1000))

log "build ping (release)"
"$ROOT/scripts/build-service.sh" ping "$RESULTS/ping"

log "start ping on :$PORT (admin :$ADMIN_PORT)"
PING_HTTP_ADDR=":$PORT" PING_ADMIN_ADDR="127.0.0.1:$ADMIN_PORT" PING_LOG_LEVEL=warn \
  "$RESULTS/ping" > "$RESULTS/ping.log" 2>&1 &
PING_PID=$!
trap 'kill "$PING_PID" 2>/dev/null || true' EXIT

for _ in $(seq 1 50); do
  curl -fsS -o /dev/null "http://localhost:$ADMIN_PORT/healthz" 2>/dev/null && break
  sleep 0.1
done

log "k6 run — scenario=$SCENARIO target=$BASE_URL"
k6 run \
  -e BASE_URL="$BASE_URL" \
  -e SCENARIO="$SCENARIO" \
  --summary-export "$RESULTS/summary-$SCENARIO.json" \
  "$ROOT/benchmarks/k6-ping.js" | tee "$RESULTS/stdout-$SCENARIO.log"

log "done — results in benchmarks/results/ (summary-$SCENARIO.json)"
