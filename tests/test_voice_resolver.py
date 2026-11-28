"""Unit tests for voice target normalization, alias/PROJ matching, 4090 homophone resolver, and voice compose."""
from __future__ import annotations

import http.server
import json
import sys
import tempfile
import threading
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from approval_hub import HubStore, parse_voice_command, poll_once
from tests.test_t3_and_antifatigue import FakeGlassesClient
from voice_resolver import normalize_spoken_target, resolve_chat_target, resolve_voice_intent_with_llm


class TestVoiceResolver(unittest.TestCase):
    def test_normalize_en_and_cn_numbers_and_swa_homophones(self):
        self.assertEqual(normalize_spoken_target("PROJ eleven"), "PROJ11")
        self.assertEqual(normalize_spoken_target("普罗杰十一"), "PROJ11")
        self.assertEqual(normalize_spoken_target("破旧 零一"), "PROJ01")
        self.assertEqual(normalize_spoken_target("proj twenty three"), "PROJ23")
        self.assertEqual(normalize_spoken_target("PROJ 七十二"), "PROJ72")

    def test_resolve_swa_alias_and_4090_homophone(self):
        candidates = [
            "文件传输助手",
            "林晨",
            "PROJ01-Gateway-商务",
            "PROJ11-星辰客户群",
            "PROJ12-极光客户群",
            "PROJ50 启明工作流搭建",
        ]
        aliases = {
            "文件传输助手": ["文件助手", "传文件"],
        }
        # Alias hit
        r1 = resolve_chat_target("文件助手", candidates=candidates, aliases=aliases)
        self.assertEqual(r1["matched"], "文件传输助手")
        self.assertEqual(r1["method"], "alias")

        # Mixed English numeral PROJ eleven -> PROJ11-星辰客户群
        r2 = resolve_chat_target("PROJ eleven", candidates=candidates, aliases=aliases)
        self.assertEqual(r2["matched"], "PROJ11-星辰客户群")
        self.assertEqual(r2["method"], "swa_code_prefix")

        # Zero-padded PROJ 1 -> PROJ01-Gateway-商务
        r3 = resolve_chat_target("PROJ 1", candidates=candidates, aliases=aliases)
        self.assertEqual(r3["matched"], "PROJ01-Gateway-商务")

        # Mock 4090 LAN LLM resolving Chinese homophone "林成" -> "林晨"
        class Mock4090(http.server.BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_POST(self):
                _ = self.rfile.read(int(self.headers.get("Content-Length") or "0"))
                reply = {"matched": "林晨", "confidence": 0.93, "alternatives": [], "reason": "同音字纠错"}
                raw = json.dumps({"choices": [{"message": {"content": json.dumps(reply, ensure_ascii=False)}}]}).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

        srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Mock4090)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        try:
            r4 = resolve_chat_target(
                "林成",
                candidates=candidates,
                aliases={},
                llm_base=f"http://127.0.0.1:{srv.server_port}/v1",
                llm_model="qwen3:14b",
            )
            self.assertEqual(r4["matched"], "林晨")
            self.assertEqual(r4["method"], "lan_4090_llm")
        finally:
            srv.shutdown()
            srv.server_close()

    def test_voice_compose_command_parsing_and_two_step_guard(self):
        self.assertEqual(
            parse_voice_command("发一条消息给林成，内容是 1234"),
            {"intent": "compose_wechat", "target_spoken": "林成", "message": "1234"},
        )
        self.assertEqual(
            parse_voice_command("给文件助手发个消息说 测试一下"),
            {"intent": "compose_wechat", "target_spoken": "文件助手", "message": "测试一下"},
        )
        self.assertEqual(
            parse_voice_command("跟 PROJ eleven 说：马上处理好"),
            {"intent": "compose_wechat", "target_spoken": "PROJ eleven", "message": "马上处理好"},
        )
        self.assertEqual(
            parse_voice_command("你好，帮我发送一个消息给文件助手说测试成功"),
            {"intent": "compose_wechat", "target_spoken": "文件助手", "message": "测试成功"},
        )
        self.assertEqual(
            parse_voice_command("给林晨发消息说测试通了"),
            {"intent": "compose_wechat", "target_spoken": "林晨", "message": "测试通了"},
        )
        self.assertEqual(
            parse_voice_command("派给T三检查一下README"),
            {"intent": "create_t3_task", "instruction": "检查一下README"},
        )
        self.assertEqual(parse_voice_command("小雷，小雷。")["intent"], "ping")
        self.assertEqual(parse_voice_command("退出。")["intent"], "exit_dialog")
        self.assertEqual(parse_voice_command("结束对话")["intent"], "exit_dialog")
        self.assertEqual(parse_voice_command("你好，测试一下，发送一个消息给。")["intent"], "compose_incomplete")

        with tempfile.TemporaryDirectory() as tmp:
            store = HubStore(Path(tmp) / "hub.db")
            outbox = Path(tmp) / "outbox.jsonl"
            fc = FakeGlassesClient()
            fc.events.append({
                "sequence": 1,
                "text": "发一条消息给文件助手，内容是 1234",
                "identityBasis": "native_wake_self",
                "replyTarget": {"path": "/v1/assistant/native/reply", "wakeID": "w-compose"},
            })
            poki_called = []

            def fake_resolver(spoken: str) -> dict:
                return {"matched": "文件传输助手", "confidence": 0.98, "alternatives": [], "method": "alias"}

            res = poll_once(
                store,
                fc,
                outbox,
                poki_device="TEST-UDID",
                poki_sender=lambda **kw: poki_called.append(kw) or {"sent": True},
                poki_caller_factory=lambda: None,
                target_resolver=fake_resolver,
            )
            # MUST enter 2-step preview confirmation, NEVER auto-send immediately!
            self.assertEqual(len(poki_called), 0)
            self.assertEqual(res["voice_handled"][0]["intent"], "compose_wechat")
            self.assertEqual(res["approved"][0]["target_chat"], "文件传输助手")
            self.assertEqual(res["approved"][0]["draft_reply"], "1234")
            self.assertEqual(res["approved"][0]["dispatch"]["status"], "awaiting_second_confirm")
            self.assertTrue(any("文件传输助手" in text for _, text in fc.replies))
            store.close()

    def test_clean_hotwords_and_fast_voice_poll_and_409_hud_fallback(self):
        import importlib.util

        spec = importlib.util.spec_from_file_location(
            "sync_asr_hotwords",
            Path(__file__).resolve().parent.parent / "sync-asr-hotwords.py",
        )
        assert spec and spec.loader
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        words = mod.collect_hotwords()
        self.assertLessEqual(len(words), 24)
        self.assertIn("林晨", words)
        self.assertIn("文件传输助手", words)
        for typo in ("林城", "林成", "林程", "林澄", "林臣"):
            self.assertNotIn(typo, words)

        class HudFallbackClient(FakeGlassesClient):
            def __init__(self) -> None:
                super().__init__()
                self.todos_checked = 0
                self.hud_shown: list[tuple[str, str]] = []

            def list_local_todos(self):
                self.todos_checked += 1
                return super().list_local_todos()

            def reply_agent_event(self, event: dict, text: str, title: str = "RayNeoHub"):
                raise RuntimeError("HTTP 409: wake round expired")

            def show_hud_overlay(self, title: str, body: str, duration_s: float = 15.0):
                self.hud_shown.append((title, body))
                return {"sent": True, "channel": "captions"}

        with tempfile.TemporaryDirectory() as tmp:
            store = HubStore(Path(tmp) / "hub.db")
            outbox = Path(tmp) / "outbox.jsonl"
            fc = HudFallbackClient()
            fc.events.append({
                "sequence": 1,
                "text": "测试一下",
                "identityBasis": "native_wake_self",
                "replyTarget": {"path": "/v1/assistant/native/reply", "wakeID": "w-expired"},
            })
            res = poll_once(store, fc, outbox, check_todos=False)
            self.assertEqual(fc.todos_checked, 0)
            self.assertEqual(res["voice_handled"][0]["intent"], "ping")
            # P1-4 fix: 409 wake-round fallback uses non-blocking notification instead of locking captions HUD for 10s!
            self.assertEqual(len(fc.hud_shown), 0)
            self.assertEqual(len(fc.notifs), 1)
            self.assertIn("我在", fc.notifs[0][1])
            store.close()

    def test_hybrid_llm_voice_nlu_and_hard_no_confirm_guard(self):
        scripted_reply: dict[str, dict] = {}
        call_count = 0

        class MockIntentLLM(http.server.BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_POST(self):
                nonlocal call_count
                call_count += 1
                n = int(self.headers.get("Content-Length") or "0")
                req_obj = json.loads(self.rfile.read(n).decode("utf-8"))
                user_text = req_obj["messages"][-1]["content"]
                reply = scripted_reply.get(user_text, {"intent": "unknown"})
                raw = json.dumps({"choices": [{"message": {"content": json.dumps(reply, ensure_ascii=False)}}]}).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

        srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), MockIntentLLM)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        try:
            base = f"http://127.0.0.1:{srv.server_port}/v1"

            # 1. Natural speech -> compose_wechat (draft preview ONLY!) and create_t3_task
            scripted_reply["帮我问一下贝塔项目最近提交了什么"] = {
                "intent": "create_t3_task",
                "instruction": "查看贝塔项目最近提交了什么",
            }
            scripted_reply["跟文件助手讲一声封板大吉"] = {
                "intent": "compose_wechat",
                "target_spoken": "文件助手",
                "message": "封板大吉",
            }
            # 2. Rogue/hallucinating LLM trying to confirm/approve MUST be hard-blocked!
            scripted_reply["确认发送 7？"] = {"intent": "confirm_send", "id": 7}
            scripted_reply["好像可以发了吧"] = {"intent": "approve", "id": 7}

            r_t3 = resolve_voice_intent_with_llm("帮我问一下贝塔项目最近提交了什么", llm_base=base, llm_model="qwen-flash")
            self.assertEqual(r_t3["intent"], "create_t3_task")
            self.assertIn("贝塔", r_t3["instruction"])

            self.assertIsNone(resolve_voice_intent_with_llm("确认发送 7？", llm_base=base, llm_model="qwen-flash"))
            self.assertIsNone(resolve_voice_intent_with_llm("好像可以发了吧", llm_base=base, llm_model="qwen-flash"))

            # 3. Leading strong negation does NOT even call the LLM!
            before_calls = call_count
            self.assertIsNone(resolve_voice_intent_with_llm("不要给小王说周五见", llm_base=base, llm_model="qwen-flash"))
            self.assertEqual(call_count, before_calls)

            # 4. End-to-end poll_once with natural speech -> enters Step-1 preview, NEVER calls poki_sender!
            with tempfile.TemporaryDirectory() as tmp:
                tmp_path = Path(tmp)
                env = tmp_path / "env"
                env.write_text(f"LLM_API_BASE={base}\nLLM_API_KEY=test-key\nLLM_MODEL=qwen-flash\n", encoding="utf-8")
                store = HubStore(tmp_path / "hub.db")
                fc = FakeGlassesClient()
                fc.events.append({
                    "sequence": 1,
                    "source": "NATIVE",
                    "text": "跟文件助手讲一声封板大吉",
                    "identityBasis": "native_wake_self",
                    "replyTarget": {"path": "/v1/assistant/native/reply", "wakeID": "w-nlu"},
                })
                poki_called = []
                res = poll_once(
                    store,
                    fc,
                    tmp_path / "out.jsonl",
                    poki_device="TEST-UDID",
                    poki_sender=lambda **kw: poki_called.append(kw) or {"sent": True},
                    poki_caller_factory=lambda: None,
                    target_resolver=lambda s: {"matched": "文件传输助手", "confidence": 0.98, "method": "alias"},
                    env_file=env,
                )
                self.assertEqual(len(poki_called), 0)
                self.assertEqual(res["voice_handled"][0]["intent"], "compose_wechat")
                self.assertEqual(res["approved"][0]["draft_reply"], "封板大吉")
                self.assertEqual(res["approved"][0]["dispatch"]["status"], "awaiting_second_confirm")
                store.close()
        finally:
            srv.shutdown()
            srv.server_close()


if __name__ == "__main__":
    unittest.main()
