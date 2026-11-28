"""Tests for unified remote actions (Mac hotkeys / BLE HID ring / numberless voice commands)."""
from __future__ import annotations

import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from approval_hub import HubStore, action_cancel, action_confirm, action_next, parse_voice_command, poll_once
from tests.test_t3_and_antifatigue import FakeGlassesClient
from triage_engine import DecisionItem


class TestRemoteActions(unittest.TestCase):
    def test_numberless_voice_commands_and_next_confirm_cancel(self):
        self.assertEqual(parse_voice_command("下一条"), {"intent": "next_item"})
        self.assertEqual(parse_voice_command("确认发送"), {"intent": "confirm_focused"})
        self.assertEqual(parse_voice_command("取消"), {"intent": "cancel_focused"})

        with tempfile.TemporaryDirectory() as tmp:
            store = HubStore(Path(tmp) / "hub.db")
            outbox = Path(tmp) / "outbox.jsonl"
            fc = FakeGlassesClient()
            store.upsert_items([
                DecisionItem("a1", "manual", "rayneo-hub", "wechat_reply", "文件传输助手", "测试1", "内容一", 1, "L2", "low"),
                DecisionItem("a2", "manual", "rayneo-hub", "wechat_reply", "文件传输助手", "测试2", "内容二", 1, "L2", "low"),
            ])

            # 1. Next cycles focus to #1, then #2, then wraps back to #1
            n1 = action_next(store, fc)
            self.assertEqual(n1["focused"]["id"], 1)
            n2 = action_next(store, fc)
            self.assertEqual(n2["focused"]["id"], 2)

            # 2. Confirm #2 -> Step 1 enters awaiting_second_confirm (does NOT send yet)
            sent_calls = []
            c1 = action_confirm(
                store, fc, outbox,
                poki_device="TEST-UDID",
                poki_sender=lambda **kw: sent_calls.append(kw) or {"sent": True},
                poki_caller_factory=lambda: None,
            )
            self.assertEqual(c1["step"], 1)
            self.assertEqual(len(sent_calls), 0)
            self.assertEqual(store.get_decision(2)["status"], "awaiting_second_confirm")

            # 3. Confirm #2 again -> Step 2 sends via Poki!
            c2 = action_confirm(
                store, fc, outbox,
                poki_device="TEST-UDID",
                poki_sender=lambda **kw: sent_calls.append(kw) or {"sent": True, "audit_screenshot": "/tmp/a.png"},
                poki_caller_factory=lambda: None,
            )
            self.assertEqual(c2["step"], 2)
            self.assertEqual(len(sent_calls), 1)
            self.assertEqual(store.get_decision(2)["execution_status"], "sent_poki")

            # 4. Numberless voice "取消" dismisses remaining focused item #1
            fc.events.append({
                "sequence": 1,
                "text": "取消",
                "identityBasis": "native_wake_self",
                "replyTarget": {"path": "/v1/assistant/native/reply", "wakeID": "w-cancel"},
            })
            p = poll_once(store, fc, outbox, poki_device="TEST-UDID")
            self.assertEqual(p["dismissed"], [1])
            self.assertEqual(store.get_decision(1)["status"], "dismissed")
            store.close()


if __name__ == "__main__":
    unittest.main()
