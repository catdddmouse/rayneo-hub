#!/usr/bin/env python3
"""Instant single-key Mac & Bluetooth HID Ring remote controller for RayNeo Hub.

Zero macOS Accessibility permissions needed. Works from any Terminal window AND directly
with Bluetooth HID touch/clicker rings (arrow keys / Enter / Space / Backspace).

Keys:
  → / ↓ / n / Space : Next item & preview full draft on glasses HUD
  Enter / y         : Confirm (1st press = preview + arm; 2nd press = silent background send)
  Backspace / x / ← : Cancel / dismiss focused item
  s                 : Sync latest WeChat L2 digest
  q                 : Quit
"""
from __future__ import annotations

import json
import subprocess
import sys
import termios
import tty
from pathlib import Path

HUB = Path(__file__).resolve().parent / "approval_hub.py"
PY = sys.executable


def _run_action(*args: str) -> None:
    proc = subprocess.run([PY, str(HUB), *args], capture_output=True, text=True)
    out = (proc.stdout or proc.stderr or "").strip()
    try:
        data = json.loads(out)
        if "focused" in data and data["focused"]:
            f = data["focused"]
            print(f"\r\n👉 [{data.get('index', 1)}/{data.get('remaining', 1)}] #{f['id']} ({f['status']}) → {f['target_chat']}")
            print(f"   摘要: {f['summary']}")
            print(f"   拟发: {f['draft_reply']}")
        elif data.get("action") == "confirm":
            did = data.get("decision_id")
            st = ((data.get("record") or {}).get("dispatch") or {}).get("status", data.get("status"))
            print(f"\r\n✅ 确认 #{did} (第{data.get('step', '?')}步) -> {st}")
        elif data.get("action") == "cancel":
            print(f"\r\n🚫 已跳过 #{data.get('decision_id')} (剩余 {data.get('remaining', 0)} 条)")
        else:
            print(f"\r\n{out[:240]}")
    except json.JSONDecodeError:
        print(f"\r\n{out[:240]}")


def _read_key() -> str:
    fd = sys.stdin.fileno()
    old = termios.tcgetattr(fd)
    try:
        tty.setraw(fd)
        ch = sys.stdin.read(1)
        if ch == "\x1b":
            # Arrow key escape sequence (\x1b[C = Right, \x1b[D = Left, \x1b[B = Down, \x1b[A = Up)
            seq = sys.stdin.read(2)
            return ch + seq
        return ch
    finally:
        termios.tcsetattr(fd, termios.TCSADRAIN, old)


def main() -> int:
    print("============================================================")
    print(" RayNeo Hub 极速单键遥控器（适配 Mac 键盘 & 蓝牙 HID 触控戒指）")
    print(" [→ / ↓ / n / 空格] 下一条并推镜片看原文")
    print(" [回车 / y]         确认（第1下预览核对，第2下静默发出）")
    print(" [← / 退格 / x]     跳过 / 取消拦截")
    print(" [s] 同步最新 L2   [q] 退出")
    print("============================================================")
    _run_action("action", "status")
    while True:
        key = _read_key()
        if key in ("q", "Q", "\x03"):
            print("\r\n已退出遥控器。")
            return 0
        if key in ("n", "N", " ", "\x1b[C", "\x1b[B"):
            _run_action("action", "next", "--channel", "mac_remote")
        elif key in ("\r", "\n", "y", "Y"):
            _run_action("action", "confirm", "--channel", "mac_remote")
        elif key in ("x", "X", "\x7f", "\x08", "\x1b[D"):
            _run_action("action", "cancel", "--channel", "mac_remote")
        elif key in ("s", "S"):
            print("\r\n🔄 正在同步最新 L2...")
            _run_action("sync", "--max-todos", "3")


if __name__ == "__main__":
    raise SystemExit(main())
