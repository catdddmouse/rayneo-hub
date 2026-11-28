"""Tests for Android-first ntfy PushChannel, truthful delivery reporting, and Route A HUD no-op."""
from __future__ import annotations

import http.server
import json
import sys
import tempfile
import threading
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from approval_hub import HubStore, action_confirm, action_next, sync_to_glasses
from notifier import HubNotifier, send_ntfy_push
from triage_engine import DecisionItem


class TestAndroidNtfyRouteA(unittest.TestCase):
    def test_ntfy_push_truthful_failure_and_success_and_hud_noop(self):
        received: list[dict] = []
        fail_mode = {"fail": True}

        class FakeNtfy(http.server.BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_POST(self):
                n = int(self.headers.get("Content-Length") or "0")
                payload = json.loads(self.rfile.read(n).decode("utf-8"))
                received.append({"path": self.path, "auth": self.headers.get("Authorization"), "payload": payload})
                if fail_mode["fail"]:
                    raw = json.dumps({"error": "upstream_down"}).encode("utf-8")
                    self.send_response(503)
                else:
                    raw = json.dumps({"id": "ntfy-1", "topic": payload.get("topic")}).encode("utf-8")
                    self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

        srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), FakeNtfy)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        try:
            ntfy_url = f"http://127.0.0.1:{srv.server_port}/demo-rayneo-secret"

            with tempfile.TemporaryDirectory() as tmp:
                store = HubStore(Path(tmp) / "hub.db")
                outbox = Path(tmp) / "outbox.jsonl"
                env_file = Path(tmp) / "env"
                env_file.write_text("", encoding="utf-8")
                notifier = HubNotifier(
                    env_file=env_file,
                    ntfy_url=ntfy_url,
                    ntfy_token="tk-123",
                    bark_url="",
                    webhook_url="",
                    probe_openrayneo=False,
                )
                self.assertEqual(notifier.active_channels, ["ntfy"])

                store.upsert_items([
                    DecisionItem("ra1", "swato_client", "alpha-api", "wechat_reply", "文件传输助手", "路线A测试", "私密草稿正文不应泄露到锁屏", 1, "L2", "low"),
                ])

                # 1. P0-3 Regression: when ntfy returns 503, sync MUST NOT mark pushed or deduct daily quota!
                fail_sync = sync_to_glasses(store, notifier, {}, include_l1=False, env_file=env_file)
                self.assertFalse(fail_sync["notification_sent"])
                self.assertEqual(fail_sync["pushed_via_notify"], [])
                self.assertEqual(store.daily_push_count(), 0)
                self.assertIsNone(store.get_decision(1)["glasses_todo_id"])

                # 2. P0-3 Regression: --no-notify MUST NOT mark pushed or deduct quota!
                no_notify = sync_to_glasses(store, notifier, {}, push_notification=False, include_l1=False, env_file=env_file)
                self.assertFalse(no_notify["notification_sent"])
                self.assertEqual(store.daily_push_count(), 0)

                # 3. Now ntfy succeeds -> marks pushed, deducts quota, sends UTF-8 JSON with redacted summary!
                fail_mode["fail"] = False
                ok_sync = sync_to_glasses(store, notifier, {}, include_l1=False, env_file=env_file)
                self.assertTrue(ok_sync["notification_sent"])
                self.assertEqual(ok_sync["pushed_via_notify"], [1])
                self.assertEqual(store.daily_push_count(), 1)
                self.assertEqual(received[-1]["auth"], "Bearer tk-123")
                self.assertEqual(received[-1]["payload"]["topic"], "demo-rayneo-secret")
                # Redaction check: raw draft text not leaked to lockscreen push
                self.assertNotIn("私密草稿正文", received[-1]["payload"]["message"])

                # 4. P0-3 Regression: action_next in Route A MUST NOT spam phone notifications!
                before_count = len(received)
                action_next(store, notifier)
                self.assertEqual(len(received), before_count)

                # 5. Direct ntfy helper supports native Android action buttons
                btn_res = send_ntfy_push(
                    ntfy_url,
                    "待拍板 #1",
                    "测试按钮",
                    actions=[{"action": "http", "label": "✓ 确认", "url": "http://100.64.0.1:8778/v1/action/confirm?token=abc", "method": "POST"}],
                )
                self.assertTrue(btn_res["sent"])
                self.assertEqual(len(received[-1]["payload"]["actions"]), 1)

                # 6. Mac floating board 2-step Poki confirm works cleanly without OpenRayneoBridge
                poki_sent = []
                c1 = action_confirm(
                    store, notifier, outbox,
                    decision_id=1,
                    expected_revision=1,
                    expected_status="pending",
                    poki_device="TEST-IPHONE-MINI",
                    poki_sender=lambda **kw: poki_sent.append(kw) or {"sent": True},
                    poki_caller_factory=lambda: None,
                    env_file=env_file,
                )
                self.assertEqual(c1["step"], 1)
                self.assertEqual(len(poki_sent), 0)

                c2 = action_confirm(
                    store, notifier, outbox,
                    decision_id=1,
                    expected_revision=1,
                    expected_status="awaiting_second_confirm",
                    poki_device="TEST-IPHONE-MINI",
                    poki_sender=lambda **kw: poki_sent.append(kw) or {"sent": True, "audit_screenshot": "/tmp/a.png"},
                    poki_caller_factory=lambda: None,
                    env_file=env_file,
                )
                self.assertEqual(c2["step"], 2)
                self.assertEqual(len(poki_sent), 1)
                self.assertEqual(store.get_decision(1)["execution_status"], "sent_poki")
                store.close()
        finally:
            srv.shutdown()
            srv.server_close()


if __name__ == "__main__":
    unittest.main()
