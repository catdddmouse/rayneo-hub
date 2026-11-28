#!/bin/sh
# Start RayNeo Hub stack (backend-aware messaging adapter + Watcher/Reconciler + Hub HTTP Server).
set -eu
ROOT="$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)"
STATE_DIR="$HOME/.local/share/rayneo-hub/run"
mkdir -p "$STATE_DIR"

ENV_FILE="$HOME/.config/rayneo-hub/env"
read_env_val() {
  key="$1"
  if [ -f "$ENV_FILE" ]; then
    grep -E "^${key}=" "$ENV_FILE" 2>/dev/null | tail -n 1 | cut -d= -f2- | tr -d '"' | tr -d "'" || true
  fi
}

BACKEND="${WECHAT_SENDER_BACKEND:-$(read_env_val WECHAT_SENDER_BACKEND)}"
BACKEND="$(printf '%s' "$BACKEND" | tr '[:upper:]' '[:lower:]')"
if [ -z "$BACKEND" ]; then
  if [ -f "$HOME/.config/agent-vscreen/env" ]; then
    BACKEND="vscreen"
  else
    BACKEND="poki"
  fi
fi

DEVICE_ID="${POKI_DEVICE_ID:-$(read_env_val POKI_DEVICE_ID)}"

is_alive() {
  [ -f "$1" ] && kill -0 "$(cat "$1")" 2>/dev/null
}

spawn_detached() {
  pidfile="$1"
  logfile="$2"
  shift 2
  python3 - "$pidfile" "$logfile" "$@" <<'PY'
import subprocess, sys
pidfile, logfile, *cmd = sys.argv[1:]
with open(logfile, "wb") as out:
    proc = subprocess.Popen(
        cmd,
        stdin=subprocess.DEVNULL,
        stdout=out,
        stderr=subprocess.STDOUT,
        start_new_session=True,
    )
with open(pidfile, "w", encoding="utf-8") as fh:
    fh.write(f"{proc.pid}\n")
PY
}

# Only start external Poki MCP daemon when WECHAT_SENDER_BACKEND=poki and local daemon script is installed
if [ "$BACKEND" = "poki" ]; then
  if is_alive "$STATE_DIR/poki.pid"; then
    echo "poki-mcp already running (pid $(cat "$STATE_DIR/poki.pid"))"
  elif [ -x "$ROOT/run-poki-daemon.sh" ] && [ -d "$ROOT/vendor/poki-mcp" ]; then
    POKI_MCP_APPROVAL_MODE=allow spawn_detached "$STATE_DIR/poki.pid" "$STATE_DIR/poki.log" "$ROOT/run-poki-daemon.sh"
    echo "started poki-mcp (pid $(cat "$STATE_DIR/poki.pid"))"
    sleep 2
  else
    echo "poki-mcp skipped (external Poki MCP not installed under vendor/poki-mcp)"
  fi
else
  echo "wechat backend=$BACKEND (poki-mcp not needed)"
fi

if is_alive "$STATE_DIR/watcher.pid"; then
  echo "rayneo-watcher already running (pid $(cat "$STATE_DIR/watcher.pid"))"
else
  if [ "$BACKEND" = "poki" ] && [ -n "$DEVICE_ID" ]; then
    spawn_detached "$STATE_DIR/watcher.pid" "$STATE_DIR/watcher.log" python3 "$ROOT/approval_hub.py" watch --interval 0.5 --reconcile-interval 20 --poki-device "$DEVICE_ID" --enable-t3
  else
    spawn_detached "$STATE_DIR/watcher.pid" "$STATE_DIR/watcher.log" python3 "$ROOT/approval_hub.py" watch --interval 0.5 --reconcile-interval 20 --enable-t3
  fi
  echo "started rayneo-watcher (pid $(cat "$STATE_DIR/watcher.pid"))"
fi

if is_alive "$STATE_DIR/hub-server.pid"; then
  echo "rayneo-hub-server already running (pid $(cat "$STATE_DIR/hub-server.pid"))"
else
  spawn_detached "$STATE_DIR/hub-server.pid" "$STATE_DIR/hub-server.log" python3 "$ROOT/hub_server.py" --enable-t3
  echo "started rayneo-hub-server (pid $(cat "$STATE_DIR/hub-server.pid"))"
fi
