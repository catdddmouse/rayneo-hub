#!/bin/sh
# Daily zero-token rhythm runner for RayNeo Hub (08:30 morning / 12:30 noon / 18:30 evening).
set -eu
ROOT="$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)"
LOG_DIR="$HOME/.local/share/rayneo-hub/logs"
mkdir -p "$LOG_DIR"
LOG_FILE="$LOG_DIR/rhythm.log"
PYTHON_BIN="/opt/homebrew/bin/python3"
if [ ! -x "$PYTHON_BIN" ]; then
  PYTHON_BIN="$(command -v python3)"
fi

MODE="${1:-morning}"
TS="$(date '+%Y-%m-%d %H:%M:%S')"
echo "=== [$TS] rayneo-hub rhythm: $MODE ===" >> "$LOG_FILE"

case "$MODE" in
  morning)
    # 08:30: L2 urgent only, max 3 pushed to glasses
    "$PYTHON_BIN" "$ROOT/approval_hub.py" sync --max-todos 3 --write-report morning >> "$LOG_FILE" 2>&1
    ;;
  noon)
    # 12:30: L1 batch review (max 5, still respects hard daily cap 8)
    "$PYTHON_BIN" "$ROOT/approval_hub.py" sync --include-l1 --max-todos 5 --write-report noon >> "$LOG_FILE" 2>&1
    ;;
  evening)
    # 18:30: trust-building audit summary (zero new decisions)
    "$PYTHON_BIN" "$ROOT/approval_hub.py" evening-report >> "$LOG_FILE" 2>&1
    ;;
  *)
    echo "Usage: $0 {morning|noon|evening}" >&2
    exit 2
    ;;
esac
