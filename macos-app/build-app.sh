#!/bin/sh
# Build & install native macOS Menu Bar + Floating HUD client to /Applications/RayNeoHubBar.app
set -eu
DIR="$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)"
ROOT="$(CDPATH= cd -- "$DIR/.." && pwd)"
APP="/Applications/RayNeoHubBar.app"
CONTENTS="$APP/Contents"
MACOS="$CONTENTS/MacOS"
RESOURCES="$CONTENTS/Resources"
BUNDLE_ID="${RAYNEO_HUB_BUNDLE_ID:-org.rayneohub.bar}"

mkdir -p "$MACOS" "$RESOURCES"

swiftc -O -swift-version 5 \
  -framework AppKit \
  -framework SwiftUI \
  -framework Carbon \
  "$DIR/RayNeoHubBar.swift" \
  -o "$MACOS/RayNeoHubBar"

# Generate native macOS AppIcon.icns from assets/logo.png if present
LOGO_PNG="$ROOT/assets/logo.png"
ICON_PLIST_ENTRY=""
if [ -f "$LOGO_PNG" ] && command -v sips >/dev/null 2>&1 && command -v iconutil >/dev/null 2>&1; then
  ICONSET_TMP="$(mktemp -d)/AppIcon.iconset"
  mkdir -p "$ICONSET_TMP"
  for sz in 16 32 128 256 512; do
    sips -z "$sz" "$sz" "$LOGO_PNG" --out "$ICONSET_TMP/icon_${sz}x${sz}.png" >/dev/null 2>&1 || true
    sz2=$((sz * 2))
    sips -z "$sz2" "$sz2" "$LOGO_PNG" --out "$ICONSET_TMP/icon_${sz}x${sz}@2x.png" >/dev/null 2>&1 || true
  done
  if iconutil -c icns "$ICONSET_TMP" -o "$RESOURCES/AppIcon.icns" 2>/dev/null; then
    ICON_PLIST_ENTRY="  <key>CFBundleIconFile</key>
  <string>AppIcon</string>"
  fi
  rm -rf "$(dirname "$ICONSET_TMP")"
fi

cat > "$CONTENTS/Info.plist" <<PLIST
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>CFBundleDevelopmentRegion</key>
  <string>zh_CN</string>
  <key>CFBundleExecutable</key>
  <string>RayNeoHubBar</string>
  <key>CFBundleIdentifier</key>
  <string>${BUNDLE_ID}</string>
${ICON_PLIST_ENTRY}
  <key>RayNeoHubRoot</key>
  <string>${ROOT}</string>
  <key>CFBundleInfoDictionaryVersion</key>
  <string>6.0</string>
  <key>CFBundleName</key>
  <string>RayNeoHubBar</string>
  <key>CFBundleDisplayName</key>
  <string>RayNeoHub</string>
  <key>CFBundlePackageType</key>
  <string>APPL</string>
  <key>CFBundleShortVersionString</key>
  <string>0.1.0</string>
  <key>CFBundleVersion</key>
  <string>1</string>
  <key>LSMinimumSystemVersion</key>
  <string>14.0</string>
  <key>NSHighResolutionCapable</key>
  <true/>
</dict>
</plist>
PLIST

codesign --force --deep --sign - "$APP" >/dev/null 2>&1 || true
echo "Built and installed: $APP"
ls -lh "$MACOS/RayNeoHubBar"
