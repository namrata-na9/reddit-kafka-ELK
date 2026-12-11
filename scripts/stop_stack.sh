#!/usr/bin/env bash
# Stop everything started by start_stack.sh (in reverse order).
source "$(dirname "$0")/_common.sh"

for name in kibana logstash elasticsearch kafka; do
  pidfile="$PIDS/$name.pid"
  [[ -f "$pidfile" ]] || continue
  pid=$(cat "$pidfile")
  if kill -0 "$pid" 2>/dev/null; then
    log "stopping $name (pid $pid)"
    kill "$pid"
    for _ in $(seq 1 30); do kill -0 "$pid" 2>/dev/null || break; sleep 1; done
  fi
  rm -f "$pidfile"
done
log "stopped"
