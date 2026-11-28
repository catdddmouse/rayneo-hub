"""Unit tests for OCR-resilient Guarded Poki WeChat sender."""
from __future__ import annotations

import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from poki_wechat_sender import GuardrailAbort, assert_chat_header_matches, send_wechat_guarded


class TestPokiWeChatSender(unittest.TestCase):
    def test_header_verification_exact_and_group_count(self):
        assert_chat_header_matches(
            "文件传输助手",
            {"elements": [{"text": "＜14", "frame": {"x": 16, "y": 63, "width": 30, "height": 20}}, {"text": "文件传输助手", "frame": {"x": 120, "y": 63, "width": 120, "height": 20}}]},
        )
        assert_chat_header_matches(
            "PROJ01-测试群",
            {"elements": [{"text": "PROJ01-测试群(18)", "frame": {"x": 100, "y": 63, "width": 140, "height": 20}}]},
        )
        with self.assertRaises(GuardrailAbort):
            assert_chat_header_matches(
                "PROJ01-测试群",
                {"elements": [{"text": "PROJ02-其他客户群(18)", "frame": {"x": 100, "y": 63, "width": 140, "height": 20}}]},
            )

    def test_blocks_unlisted_target(self):
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaises(GuardrailAbort) as ctx:
                send_wechat_guarded(
                    device="test-udid",
                    target_chat="PROJ01-未授权客户群",
                    message="测试",
                    call_tool=lambda t, a: {},
                    allowlist_path=Path(tmp) / "allowlist.txt",
                    audit_dir=Path(tmp) / "audit",
                )
            self.assertIn("NOT in allowlist", str(ctx.exception))

    def test_ocr_search_send_and_unverified_abort(self):
        with tempfile.TemporaryDirectory() as tmp:
            calls: list[tuple[str, dict]] = []
            ocr_round = 0

            def fake_call(tool: str, args: dict):
                nonlocal ocr_round
                calls.append((tool, args))
                if tool == "list_elements":
                    ocr_round += 1
                    if ocr_round == 1:
                        # WeChat main chat list (target not directly visible -> triggers Search)
                        return {
                            "elements": [
                                {"text": "微信", "frame": {"x": 170, "y": 60, "width": 40, "height": 20}},
                                {"text": "搜索", "frame": {"x": 150, "y": 115, "width": 80, "height": 20}},
                                {"text": "微信", "frame": {"x": 30, "y": 760, "width": 40, "height": 20}},
                                {"text": "通讯录", "frame": {"x": 120, "y": 760, "width": 50, "height": 20}},
                                {"text": "发现", "frame": {"x": 220, "y": 760, "width": 40, "height": 20}},
                                {"text": "我", "frame": {"x": 310, "y": 760, "width": 30, "height": 20}},
                            ]
                        }
                    if ocr_round == 2:
                        # After tapping bottom WeChat tab
                        return {
                            "elements": [
                                {"text": "微信", "frame": {"x": 170, "y": 60, "width": 40, "height": 20}},
                                {"text": "搜索", "frame": {"x": 150, "y": 115, "width": 80, "height": 20}},
                            ]
                        }
                    if ocr_round == 3:
                        # Search results screen
                        return {
                            "elements": [
                                {"text": "功能", "frame": {"x": 13, "y": 137, "width": 40, "height": 18}},
                                {"text": "文件传输助手", "frame": {"x": 61, "y": 185, "width": 110, "height": 20}},
                            ]
                        }
                    # Inside target chat (rounds 4 and 5)
                    return {
                        "elements": [
                            {"text": "＜14", "frame": {"x": 16, "y": 63, "width": 30, "height": 20}},
                            {"text": "文件传输助手", "frame": {"x": 120, "y": 63, "width": 120, "height": 20}},
                            {"text": "发送", "frame": {"x": 317, "y": 703, "width": 31, "height": 18}},
                        ]
                    }
                if tool == "type_text":
                    return {"sent": True, "text_verified": True}
                return {"sent": True}

            res = send_wechat_guarded(
                device="test-udid",
                target_chat="文件传输助手",
                message="雷鸟眼镜拍板测试",
                call_tool=fake_call,
                allowlist_path=Path(tmp) / "allowlist.txt",
                audit_dir=Path(tmp) / "audit",
            )
            self.assertEqual(res["status"], "sent_and_audited")
            step_names = [s["step"] for s in res["steps"]]
            self.assertIn("open_search", step_names)
            self.assertIn("type_search_target", step_names)
            self.assertIn("verify_header_after_open", step_names)
            self.assertIn("tap_send_button", step_names)

            # Abort if type_text reports text_verified=False
            def bad_type(tool: str, args: dict):
                if tool == "list_elements":
                    return {"elements": [{"text": "文件传输助手", "frame": {"x": 120, "y": 63, "width": 120, "height": 20}}]}
                if tool == "type_text":
                    return {"sent": True, "text_verified": False}
                return {"sent": True}

            with self.assertRaises(GuardrailAbort):
                send_wechat_guarded(
                    device="test-udid",
                    target_chat="文件传输助手",
                    message="不应发出",
                    call_tool=bad_type,
                    allowlist_path=Path(tmp) / "allowlist.txt",
                    audit_dir=Path(tmp) / "audit",
                )

    def test_back_out_from_other_chat_with_unicode_angle_bracket_chevron(self):
        """Regression for #41: iOS Vision OCR emits U+3008 '〈18' on back button inside 文件传输助手."""
        with tempfile.TemporaryDirectory() as tmp:
            allow = Path(tmp) / "allowlist.txt"
            allow.write_text("文件传输助手\n林晨\n", encoding="utf-8")
            calls: list[tuple[str, dict]] = []
            stage = 0

            def fake_call(tool: str, args: dict):
                nonlocal stage
                calls.append((tool, args))
                if tool == "tap":
                    # Tapping back button from 文件传输助手 -> main WeChat list
                    if stage == 0 and args.get("x", 999) < 80 and args.get("y", 999) < 115:
                        stage = 1
                    # Tapping 林晨 directly from main WeChat list -> 林晨 chat
                    elif stage == 1 and 125 < args.get("y", 0) < 700:
                        stage = 2
                    return {"sent": True}
                if tool == "list_elements":
                    if stage == 0:
                        return {
                            "elements": [
                                {"text": "〈18", "frame": {"x": 16, "y": 66, "width": 38, "height": 14}},
                                {"text": "文件传输助手", "frame": {"x": 135, "y": 63, "width": 102, "height": 22}},
                                {"text": "可按住 转文字", "frame": {"x": 122, "y": 744, "width": 90, "height": 16}},
                            ]
                        }
                    if stage == 1:
                        return {
                            "elements": [
                                {"text": "微信(18)", "frame": {"x": 150, "y": 60, "width": 70, "height": 20}},
                                {"text": "搜索", "frame": {"x": 160, "y": 110, "width": 50, "height": 18}},
                                {"text": "林晨", "frame": {"x": 70, "y": 240, "width": 50, "height": 20}},
                                {"text": "通讯录", "frame": {"x": 120, "y": 760, "width": 50, "height": 20}},
                                {"text": "发现", "frame": {"x": 220, "y": 760, "width": 40, "height": 20}},
                                {"text": "我", "frame": {"x": 310, "y": 760, "width": 30, "height": 20}},
                            ]
                        }
                    return {
                        "elements": [
                            {"text": "〈18", "frame": {"x": 16, "y": 66, "width": 38, "height": 14}},
                            {"text": "林晨", "frame": {"x": 160, "y": 63, "width": 48, "height": 22}},
                            {"text": "发送", "frame": {"x": 317, "y": 703, "width": 31, "height": 18}},
                        ]
                    }
                if tool == "type_text":
                    return {"sent": True, "text_verified": True}
                return {"sent": True}

            res = send_wechat_guarded(
                device="test-udid",
                target_chat="林晨",
                message="你好",
                call_tool=fake_call,
                allowlist_path=allow,
                audit_dir=Path(tmp) / "audit",
                lock_dir=Path(tmp) / "locks",
            )
            self.assertEqual(res["status"], "sent_and_audited")
            step_names = [s["step"] for s in res["steps"]]
            self.assertIn("back_out", step_names)
            self.assertIn("tap_visible_chat", step_names)
            self.assertEqual(res["steps"][0], {"step": "launch_app", "skipped": "already_in_wechat_ocr"})


if __name__ == "__main__":
    unittest.main()
