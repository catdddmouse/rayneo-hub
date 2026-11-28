#!/bin/sh
# Install & load macOS LaunchAgents for the 08:30 / 12:30 / 18:30 zero-token rhythm.
set -eu
ROOT="$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)"
AGENTS_DIR="$HOME/Library/LaunchAgents"
LOG_DIR="$HOME/.local/share/rayneo-hub/logs"
mkdir -p "$AGENTS_DIR" "$LOG_DIR"
chmod +x "$ROOT/run-rhythm.sh"

install_job() {
  name="$1"
  hour="$2"
  minute="$3"
  prefix="${RAYNEO_LAUNCHD_PREFIX:-org.rayneohub}"
  label="${prefix}.$name"
  plist="$AGENTS_DIR/$label.plist"

  cat > "$plist" <<EOF
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key>
  <string>$label</string>
  <key>ProgramArguments</key>
  <array>
    <string>/bin/sh</string>
    <string>$ROOT/run-rhythm.sh</string>
    <string>$name</string>
  </array>
  <key>StartCalendarInterval</key>
  <dict>
    <key>Hour</key>
    <integer>$hour</integer>
    <key>Minute</key>
    <integer>$minute</integer>
  </dict>
  <key>StandardOutPath</key>
  <string>$LOG_DIR/$name.stdout.log</string>
  <key>StandardErrorPath</key>
  <string>$LOG_DIR/$name.stderr.log</string>
  <key>EnvironmentVariables</key>
  <dict>
    <key>TZ</key>
    <string>Asia/Shanghai</string>
    <key>PATH</key>
    <string>/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin</string>
  </dict>
</dict>
</plist>
EOF

  launchctl bootout "gui/$(id -u)/$label" 2>/dev/null || true
  launchctl bootstrap "gui/$(id -u)" "$plist"
  echo "loaded $label (${hour}:$(printf '%02d' "$minute"))"
}

install_job morning 8 30
install_job noon 12 30
install_job evening 18 30
