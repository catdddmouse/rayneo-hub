#!/bin/sh
# Start optional external Poki MCP daemon (BYO, not bundled in RayNeoHub).
set -eu
ROOT="$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)"
NODE_BIN_DIR="${POKI_NODE_BIN_DIR:-$HOME/Developer/toolchains/node-v24.22.3-darwin-arm64/bin}"
if [ -d "$NODE_BIN_DIR" ]; then
  export PATH="$NODE_BIN_DIR:$PATH"
fi
# Skip slow 5s iOS Accessibility tree readbacks on tap/type_text (OCR header guardrails stay intact)
export POKI_MCP_READBACK_MS="${POKI_MCP_READBACK_MS:-0}"
POKI_MCP_DIR="${POKI_MCP_DIR:-$ROOT/vendor/poki-mcp}"
cd "$POKI_MCP_DIR"
exec node src/daemon.mjs "$@"
