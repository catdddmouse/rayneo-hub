#!/bin/sh
# Show live status of RayNeo Hub stack (backend-aware adapter + Watcher/Reconciler + Hub HTTP Server + Push Channels).
set -eu
STATE_DIR="$HOME/.local/share/rayneo-hub/run"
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

echo "wechat backend: $BACKEND"
for name in watcher hub-server; do
  pidfile="$STATE_DIR/$name.pid"
  if [ -f "$pidfile" ] && kill -0 "$(cat "$pidfile")" 2>/dev/null; then
    echo "$name: RUNNING (pid $(cat "$pidfile"))"
  else
    echo "$name: STOPPED"
  fi
done
if [ "$BACKEND" = "poki" ] || ([ -f "$STATE_DIR/poki.pid" ] && kill -0 "$(cat "$STATE_DIR/poki.pid")" 2>/dev/null); then
  if [ -f "$STATE_DIR/poki.pid" ] && kill -0 "$(cat "$STATE_DIR/poki.pid")" 2>/dev/null; then
    echo "poki: RUNNING (pid $(cat "$STATE_DIR/poki.pid"))"
  else
    echo "poki: STOPPED"
  fi
fi

HUB_PORT="$(read_env_val HUB_BIND_PORT)"
HUB_PORT="${HUB_PORT:-8778}"
echo "hub-server /health: $(curl --noproxy '*' -sS --max-time 2 "http://127.0.0.1:${HUB_PORT}/health" 2>/dev/null || echo 'UNREACHABLE')"

if [ "$BACKEND" = "vscreen" ]; then
  VS_MODEL="$(read_env_val VSCREEN_DEVICE_MODEL)"
  VS_MODEL="${VS_MODEL:-android}"
  VSCREEN_STATUS="$(curl --noproxy '*' -sS --max-time 2 http://127.0.0.1:18765/v2/ping 2>/dev/null | python3 -c 'import sys,json; d=json.load(sys.stdin); print("READY=%s v%s blocking=%s" % (d.get("ready"), d.get("version"), d.get("blocking")))' 2>/dev/null || echo 'UNREACHABLE')"
  echo "vscreen ($VS_MODEL) /v2/ping: $VSCREEN_STATUS"
fi

echo "openrayneo /health: $(curl --noproxy '*' -sS --max-time 2 http://127.0.0.1:8765/health 2>/dev/null || echo 'UNREACHABLE (ok in Android Route A)')"

COMFY_URL="$(read_env_val COMFYUI_URL)"
if [ -n "$COMFY_URL" ]; then
  echo "comfyui /queue: $(curl --noproxy '*' -sS --max-time 2 "${COMFY_URL%/}/queue" 2>/dev/null || echo 'UNREACHABLE')"
fi

if grep -q '^NTFY_URL=.' "$ENV_FILE" 2>/dev/null; then
  echo "android push (ntfy): CONFIGURED"
elif grep -q '^NOTIFY_WEBHOOK_URL=.' "$ENV_FILE" 2>/dev/null; then
  echo "android push (webhook): CONFIGURED"
else
  echo "android push (ntfy): NOT_SET (add NTFY_URL to ~/.config/rayneo-hub/env)"
fi
if grep -q '^HUB_PUBLIC_BASE_URL=.' "$ENV_FILE" 2>/dev/null; then
  echo "remote actions (public url): CONFIGURED"
else
  echo "remote actions (public url): NOT_SET (optional: add HUB_PUBLIC_BASE_URL for ntfy buttons & /ingest)"
fi
