# BYO Adapters & Integration Guide · 第三方接入与插件开发指南

RayNeoHub follows a strict **Bring Your Own (BYO)** integration philosophy:
- We **never** bundle third-party APKs, closed-source SDKs, or copyleft-encumbered (`AGPL-3.0` / `Commons Clause`) repositories into RayNeoHub.
- Instead, RayNeoHub defines clean local HTTP / CLI boundaries and Python `Protocol` interfaces in [adapters.py](adapters.py) so every user installs only the tools they actually own and trust.

---

## 1. Supported BYO External Integrations

### A. RayNeo Glasses Voice Gateway (`/v1/chat/completions`)

RayNeoHub's HTTP server ([hub_server.py](hub_server.py), default `:8778`) exposes a standard **OpenAI-compatible `/v1/chat/completions`** endpoint (supporting both JSON and SSE streaming, plus `/v1/models`):
- **Hub voice commands** (e.g. "待办汇总", "错过了什么", "给文件助手发消息说...", "派给T3...", "确认发送", "取消") are intercepted with low latency and routed through RayNeoHub's safety state machine.
- **Open-domain Q&A** transparently falls through to your configured upstream LLM (`LLM_API_BASE` / `LAN_LLM_API_BASE`).

**Compatible clients (install separately by user)**:
- Any RayNeo / Android / desktop voice assistant supporting custom OpenAI Base URL + Bearer Token (`HUB_API_TOKEN`).
- `LovelyRayNeoio` (separate community project under `AGPLv3 + Commons Clause` — keep completely separate from RayNeoHub; simply point its Custom AI Base URL to `http://<your-tailscale-ip>:8778/v1` and API Key to your `HUB_API_TOKEN`).

### B. Direct Glasses HUD & Lifelog Sync (`OpenRayneo`)

If you run `OpenRayneo` (macOS Bridge on `:8766` or Android app on `:8767`):
- Configure `OPENRAYNEO_API_URL` and `OPENRAYNEO_API_TOKEN` in `~/.config/rayneo-hub/env`.
- RayNeoHub automatically uses `/v1/captions/*` (non-blocking subtitles HUD), `/v1/teleprompter/*` (manual-scroll full-text reader), `/v1/todos`, and `/v1/records` (pull meeting transcripts + write derived results back).

### C. Android Notification Push & One-Tap Confirm (`ntfy` / `Bark` / Webhook)

Recommended zero-hardware-mod mobile loop:
1. Install `ntfy` (F-Droid / Play Store / self-hosted) on your phone and subscribe to a **high-entropy private topic**.
2. Set `NTFY_URL=https://ntfy.sh/<your-high-entropy-topic>` (or your self-hosted ntfy server) in `~/.config/rayneo-hub/env`.
3. In the RayNeo companion app, allow notifications **only** from `ntfy` to mirror onto your glasses (muting noisy chat apps).
4. Optional: Expose `hub_server.py` over a private **Tailscale** tailnet (`HUB_BIND_HOST=0.0.0.0`, `HUB_PUBLIC_BASE_URL=http://100.x.y.z:8778`) to enable native Android notification action buttons (`✓ 确认`, `✕ 跳过`, `查看/编辑`) signed with HMAC-SHA256 tokens bound to `(decision_id, revision, expected_status)`.

### D. Outbound WeChat Adapter 1 — Android Virtual Display (`Agent-VScreen 2.0.0`, Recommended)

Runs inside a background Shizuku virtual display on a spare/companion Android tablet or phone without taking over the main screen:
1. Install Shizuku + `Agent-VScreen 2.0.0` separately on your Android device and start its local HTTP API.
2. Forward port `18765` over USB/wireless ADB (`adb forward tcp:18765 tcp:18765`) and put `VSCREEN_TOKEN=...` in `~/.config/agent-vscreen/env` (`chmod 600`).
3. In `~/.config/rayneo-hub/env`:
   ```sh
   WECHAT_SENDER_BACKEND=vscreen
   VSCREEN_DEVICE_MODEL=YOUR_ADB_MODEL   # from `adb devices -l`, e.g. model:<NAME>
   # Optional: executable script supporting `status|on|off` to auto-wake a sleeping tablet
   # and automatically re-sleep it in `finally` after sending:
   # VSCREEN_WAKE_SCRIPT=~/.local/bin/my-tablet-screen.sh
   ```
4. Add exact allowed chat titles (one per line) to `~/.config/rayneo-hub/wechat-allowlist.txt`.
5. Dry-run verify without clicking Send:
   ```bash
   python3 vscreen_wechat_sender.py --target "文件传输助手" --message "hello" --dry-run
   ```

### E. Outbound WeChat Adapter 2 — iOS USB Device (`Poki MCP`, Optional)

> **License note**: Upstream `poki-mcp` is licensed under `AGPL-3.0-only` and is **not bundled** in RayNeoHub. Install it yourself in an external path (or `vendor/poki-mcp`, which is gitignored) if you prefer an iOS USB sender.

1. Set `WECHAT_SENDER_BACKEND=poki` and `POKI_DEVICE_ID=<YOUR_IOS_UDID>` in `~/.config/rayneo-hub/env`.
2. Optionally apply `patches/poki-readback-env.patch` to your local `poki-mcp` checkout if you want configurable `POKI_MCP_READBACK_MS`.
3. `./start-stack.sh` will automatically launch the external Poki daemon only when `WECHAT_SENDER_BACKEND=poki`.

### F. Coding Agent Dispatcher (`T3 Code`)

1. Install T3 Code CLI (`~/.t3/bin/t3`) and configure your projects in `~/.config/rayneo-hub/projects.json`.
2. Enable in `~/.config/rayneo-hub/env`:
   ```sh
   HUB_ENABLE_T3=1
   DAILY_T3_CAP=10
   T3_DEFAULT_PROVIDER=antigravity
   T3_DEFAULT_MODEL=gemini-4-neon
   T3_OPS_PROVIDER=antigravity
   T3_OPS_MODEL=gemini-3.8-flash
   ```
3. Read-only queries reuse a per-project sticky ops thread (no worktree churn); coding/fix tasks automatically launch an isolated `--worktree <base_branch>` thread and report back to your glasses on `done` / `waiting_input` / `failed`.

---

## 2. Writing a Custom `MessageSenderAdapter` (~30 Lines)

You can plug in Telegram, Slack, Discord, Feishu, or Email without modifying core state-machine code by implementing `MessageSenderAdapter` from [adapters.py](adapters.py):

```python
from pathlib import Path
from typing import Any, Callable
import urllib.request, json

from adapters import register_message_sender_adapter
from poki_wechat_sender import GuardrailAbort, load_allowlist

class SlackWebhookAdapter:
    name = "slack"
    sent_summary = "已通过 Slack Webhook 发送并留底"

    def resolve_device(self, explicit_device: str | None = None, env_file: Path | None = None) -> str | None:
        return "slack:default"

    def send(
        self,
        *,
        device: str,
        target_chat: str,
        message: str,
        settle_s: float = 0.4,
        total_deadline_s: float = 90.0,
        call_tool_factory: Callable[[], Any] | None = None,
    ) -> dict[str, Any]:
        # Always enforce the exact-match allowlist guardrail!
        if target_chat not in load_allowlist():
            raise GuardrailAbort(f"Target {target_chat!r} is NOT in allowlist")
        payload = json.dumps({"text": f"[{target_chat}] {message}"}).encode("utf-8")
        req = urllib.request.Request(
            "https://hooks.slack.com/services/YOUR/WEBHOOK/URL",
            data=payload,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=10) as resp:
            if resp.status >= 300:
                raise GuardrailAbort(f"Slack HTTP {resp.status}")
        return {"status": "sent_and_audited", "audit_screenshot": ""}

register_message_sender_adapter(SlackWebhookAdapter())
```

### Design Checklist for New Adapters
- **Fail closed**: Unknown targets, missing auth, or ambiguous UI states must raise `GuardrailAbort` (never guess and click).
- **Never leak plaintext in logs**: Use `hub_logging.log_event()` so tokens/keys are automatically redacted.
- **Keep core stdlib-only**: If your adapter needs extra pip packages, guard imports lazily inside the adapter class so core tests stay zero-dependency.
- **Add unit tests**: Mock external HTTP/CLI calls in `tests/test_<your_adapter>.py` and verify `python3 -m unittest discover -s tests -v` passes offline.
