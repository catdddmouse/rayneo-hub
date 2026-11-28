#!/bin/sh
# Unload & remove macOS LaunchAgents for the 08:30 / 12:30 / 18:30 rhythm.
set -eu
AGENTS_DIR="$HOME/Library/LaunchAgents"
prefix="${RAYNEO_LAUNCHD_PREFIX:-org.rayneohub}"
for name in morning noon evening; do
  label="${prefix}.$name"
  plist="$AGENTS_DIR/$label.plist"
  launchctl bootout "gui/$(id -u)/$label" 2>/dev/null || true
  rm -f "$plist"
  echo "removed $label"
done
