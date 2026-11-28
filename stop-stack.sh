#!/bin/sh
# Gracefully stop Hub HTTP server, RayNeo Hub watcher, and Poki MCP daemon.
set -eu
STATE_DIR="$HOME/.local/share/rayneo-hub/run"
for name in hub-server watcher poki; do
  pidfile="$STATE_DIR/$name.pid"
  if [ -f "$pidfile" ]; then
    pid="$(cat "$pidfile")"
    if kill -0 "$pid" 2>/dev/null; then
      kill "$pid" 2>/dev/null || true
      echo "stopped $name (pid $pid)"
    fi
    rm -f "$pidfile"
  fi
done
