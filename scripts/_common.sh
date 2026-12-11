#!/usr/bin/env bash
# Shared helpers for the stack scripts. Sourced, not executed.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
if [[ -f "$ROOT/.env" ]]; then
  set -a; source "$ROOT/.env"; set +a
else
  echo "No .env found - copy .env.example to .env first." >&2
  exit 1
fi

: "${KAFKA_HOME:?set KAFKA_HOME in .env}"
: "${ES_HOME:?set ES_HOME in .env}"
: "${LOGSTASH_HOME:?set LOGSTASH_HOME in .env}"
: "${KIBANA_HOME:?set KIBANA_HOME in .env}"

DATA="$ROOT/.data"
LOGS="$ROOT/.logs"
PIDS="$DATA/pids"
mkdir -p "$DATA" "$LOGS" "$PIDS"

log() { printf '\033[1;34m[stack]\033[0m %s\n' "$*"; }

# wait_for <name> <cmd...>: retry a health check for up to ~3 minutes.
wait_for() {
  local name=$1; shift
  for _ in $(seq 1 90); do
    if "$@" >/dev/null 2>&1; then log "$name is up"; return 0; fi
    sleep 2
  done
  echo "$name did not become ready - see $LOGS/" >&2
  return 1
}

# start_bg <name> <cmd...>: run a service in the background, record its PID.
start_bg() {
  local name=$1; shift
  local pidfile="$PIDS/$name.pid"
  if [[ -f "$pidfile" ]] && kill -0 "$(cat "$pidfile")" 2>/dev/null; then
    log "$name already running (pid $(cat "$pidfile"))"; return 0
  fi
  log "starting $name (logs: .logs/$name.log)"
  nohup "$@" >"$LOGS/$name.log" 2>&1 &
  echo $! >"$pidfile"
}
