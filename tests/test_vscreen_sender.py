"""Unit tests for vscreen_wechat_sender (Agent-VScreen 2.0.0 guarded WeChat backend)."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from approval_hub import HubStore, _run_poki_job
from poki_wechat_sender import GuardrailAbort
from triage_engine import DecisionItem
from vscreen_wechat_sender import (
    VScreenClient,
    _parse_wechat_green_send_spot,
    assert_vscreen_chat_header_matches,
    send_wechat_via_vscreen,
)


class _FakeVScreenClient:
    def __init__(self, script: list[dict]) -> None:
        self._script = list(script)
        self.calls: list[list[str]] = []
        self.downloaded: list[tuple[str, str]] = []

    def ensure_ready(self) -> dict:
        return {"ok": True, "app": "agent-vscreen", "version": "2.0.0", "ready": True, "blocking": []}

    def run(self, args: list[str], *, timeout_s: float = 35.0) -> dict:
        self.calls.append(list(args))
        if args == ["done"]:
            return {"ok": True, "code": "OK"}
        if not self._script:
            raise AssertionError(f"Unexpected vscreen call: {args}")
        return self._script.pop(0)

    def download_screenshot(self, image_url: str, dest: Path, *, timeout_s: float = 15.0) -> bool:
        self.downloaded.append((image_url, str(dest)))
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(b"\xff\xd8\xffFAKEJPG")
        return True


class TestVScreenWeChatSender(unittest.TestCase):
    def test_blocks_unlisted_target_before_touching_device(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            allow = root / "allow.txt"
            allow.write_text("文件传输助手\n", encoding="utf-8")
            fake = _FakeVScreenClient([])
            with self.assertRaises(GuardrailAbort) as ctx:
                send_wechat_via_vscreen(
                    target_chat="陌生人",
                    message="hi",
                    vscreen_client=fake,
                    allowlist_path=allow,
                    audit_dir=root / "audit",
                    lock_dir=root / "locks",
                )
            self.assertIn("NOT in allowlist", str(ctx.exception))
            self.assertEqual(fake.calls, [])

    def test_header_verification_enforces_chatting_ui_and_exact_title(self):
        # Rejects LauncherUI even if target name appears in chat list
        with self.assertRaises(GuardrailAbort):
            assert_vscreen_chat_header_matches(
                "文件传输助手",
                {
                    "activity": "com.tencent.mm/.ui.LauncherUI",
                    "width": 1680,
                    "height": 2520,
                    "elements": [
                        {"text": "微信(74)", "x": 848, "y": 57},
                        {"text": "文件传输助手", "x": 305, "y": 272},
                        {"text": "通讯录", "x": 630, "y": 2487},
                        {"text": "发现", "x": 1052, "y": 2487},
                        {"text": "我", "x": 1474, "y": 2486},
                    ],
                },
            )
        # Rejects wrong chat in ChattingUI even if target name appears in message body (y > 140)
        with self.assertRaises(GuardrailAbort):
            assert_vscreen_chat_header_matches(
                "文件传输助手",
                {
                    "activity": "com.tencent.mm/.ui.chatting.ChattingUI",
                    "width": 1680,
                    "height": 2520,
                    "elements": [
                        {"text": "别的群(8)", "x": 838, "y": 53},
                        {"text": "文件传输助手", "x": 600, "y": 500},
                    ],
                },
            )
        # Accepts exact title & group count in ChattingUI top bar
        assert_vscreen_chat_header_matches(
            "文件传输助手",
            {
                "activity": "com.tencent.mm/.ui.chatting.ChattingUI",
                "width": 1680,
                "height": 2520,
                "elements": [{"text": "<74", "x": 106, "y": 57}, {"text": "文件传输助手", "x": 838, "y": 53}],
            },
        )
        assert_vscreen_chat_header_matches(
            "S内-供应链",
            {
                "activity": "com.tencent.mm/.ui.chatting.ChattingUI",
                "width": 1680,
                "height": 2520,
                "elements": [{"text": "S内-供应链(12)", "x": 838, "y": 53}],
            },
        )

    def test_app_in_use_aborts_cleanly_without_sending(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            allow = root / "allow.txt"
            allow.write_text("文件传输助手\n", encoding="utf-8")
            fake = _FakeVScreenClient([{"ok": False, "code": "APP_IN_USE", "notes": [{"code": "APP_IN_USE"}]}])
            with self.assertRaises(GuardrailAbort) as ctx:
                send_wechat_via_vscreen(
                    target_chat="文件传输助手",
                    message="测试",
                    vscreen_client=fake,
                    allowlist_path=allow,
                    audit_dir=root / "audit",
                    lock_dir=root / "locks",
                    settle_s=0.0,
                )
            self.assertIn("APP_IN_USE", str(ctx.exception))
            self.assertIn("aborted before send", str(ctx.exception))

    def test_search_fallback_and_full_send_and_guaranteed_done_cleanup(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            allow = root / "allow.txt"
            allow.write_text("文件传输助手\n傅毫\n", encoding="utf-8")
            launcher_screen = {
                "activity": "com.tencent.mm/.ui.LauncherUI",
                "width": 1680,
                "height": 2520,
                "elements": [
                    {"text": "微信(74)", "x": 848, "y": 57},
                    {"text": "十", "x": 1599, "y": 58},
                    {"text": "文件传输助手", "x": 305, "y": 272},
                    {"text": "通讯录", "x": 630, "y": 2487},
                    {"text": "发现", "x": 1052, "y": 2487},
                    {"text": "我", "x": 1474, "y": 2486},
                ],
            }
            fts_screen = {
                "activity": "com.tencent.mm/.plugin.fts.ui.FTSMainUI",
                "width": 1680,
                "height": 2520,
                "elements": [{"text": "Q搜索本地或网络结果", "x": 337, "y": 79}],
            }
            fts_results = {
                "activity": "com.tencent.mm/.plugin.fts.ui.FTSMainUI",
                "width": 1680,
                "height": 2520,
                "elements": [
                    {"text": "傅毫", "x": 337, "y": 79},
                    {"text": "联系人", "x": 120, "y": 220},
                    {"text": "傅毫", "x": 310, "y": 360},
                ],
            }
            chat_screen = {
                "activity": "com.tencent.mm/.ui.chatting.ChattingUI",
                "width": 1680,
                "height": 2520,
                "elements": [
                    {"text": "<74", "x": 106, "y": 57},
                    {"text": "傅毫", "x": 838, "y": 53},
                    {"text": "可按住 转文字", "x": 792, "y": 2452},
                ],
            }
            chat_with_send = {
                "activity": "com.tencent.mm/.ui.chatting.ChattingUI",
                "width": 1680,
                "height": 2520,
                "image": "http://127.0.0.1:18765/v2/shot/vscreen_test.jpg",
                "elements": [
                    {"text": "<74", "x": 106, "y": 57},
                    {"text": "傅毫", "x": 838, "y": 53},
                    {"text": "发送", "x": 1560, "y": 1520},
                ],
            }
            empty_spots = {
                "ok": True,
                "code": "OK",
                "text": "Color spots:\nS1 blob(hollow) #4E4E4E (1526,2452) 68x64\nS3 blob #4E4E4E (1622,2452) 68x64\n",
            }
            fake = _FakeVScreenClient(
                [
                    {"ok": True, "code": "OK", "screen": launcher_screen},  # launch
                    {"ok": True, "code": "OK", "screen": fts_screen},  # tap search icon
                    {"ok": True, "code": "OK", "screen": fts_results},  # focus + clear + type 傅毫
                    {"ok": True, "code": "OK", "screen": fts_results},  # wait 0.8s refresh
                    {"ok": True, "code": "OK", "screen": chat_screen},  # tap search result
                    empty_spots,  # pre-type live spots check (no stale draft)
                    {"ok": True, "code": "OK", "screen": chat_with_send},  # tap + wait + type message
                    {"ok": True, "code": "OK", "screen": chat_with_send},  # tap 发送
                    {"ok": True, "code": "OK", "screen": chat_with_send},  # post-send wait 0.8s
                ]
            )
            res = send_wechat_via_vscreen(
                target_chat="傅毫",
                message="收到，稍后发你",
                vscreen_client=fake,
                allowlist_path=allow,
                audit_dir=root / "audit",
                lock_dir=root / "locks",
                settle_s=0.0,
            )
            self.assertEqual(res["status"], "sent_and_audited")
            self.assertEqual(res["backend"], "agent_vscreen")
            self.assertTrue(Path(res["audit_screenshot"]).is_file())
            # Never emits bare `act --full` (which only replays cached OCR frames)
            self.assertNotIn(["act", "--full"], fake.calls)
            # Always ends with `done` cleanup
            self.assertEqual(fake.calls[-1], ["done"])

    def test_spots_green_pill_fallback_when_vscreen_ocr_cache_is_stale(self):
        # Strictly distinguishes WeChat #18C56B / #07C160 Send pill from #95EC69 chat bubble and grey icons
        self.assertEqual(
            _parse_wechat_green_send_spot(
                "S1 blob #95EC69 (1450,2200) 200x90\n"
                "S2 blob #4E4E4E (1622,2452) 68x64\n"
                "S4 blob #18C56B (1596,2452) 120x80\n",
                1680,
                2520,
            ),
            (1596, 2452),
        )
        self.assertIsNone(
            _parse_wechat_green_send_spot(
                "S1 blob #95EC69 (1560,2200) 120x80\n"
                "S2 blob(hollow) #18C56B (1596,2452) 120x80\n",
                1680,
                2520,
            )
        )

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            allow = root / "allow.txt"
            allow.write_text("文件传输助手\n", encoding="utf-8")
            # Stale OCR screen keeps '可按住 转文字' even after text is pasted
            stale_chat = {
                "activity": "com.tencent.mm/.ui.chatting.ChattingUI",
                "width": 1680,
                "height": 2520,
                "image": "http://127.0.0.1:18765/v2/shot/vscreen_live.jpg",
                "elements": [
                    {"text": "<77", "x": 106, "y": 57},
                    {"text": "文件传输助手", "x": 838, "y": 53},
                    {"text": "可按住 转文字", "x": 792, "y": 2452},
                ],
            }
            empty_spots = {"ok": True, "code": "OK", "text": "S1 blob #4E4E4E (1622,2452) 68x64\n"}
            green_spots = {"ok": True, "code": "OK", "text": "S4 blob #18C56B (1596,2452) 120x80\n"}
            fake = _FakeVScreenClient(
                [
                    {"ok": True, "code": "OK", "screen": stale_chat},  # launch (already in chat)
                    empty_spots,  # pre-type spots: box empty
                    {"ok": True, "code": "OK", "screen": stale_chat},  # type (OCR cache stale!)
                    green_spots,  # live spots detects green Send pill at (1596, 2452)
                    {"ok": True, "code": "OK", "screen": stale_chat},  # tap 1596 2452
                    {"ok": True, "code": "OK", "screen": stale_chat},  # wait 0.8s audit shot
                ]
            )
            res = send_wechat_via_vscreen(
                target_chat="文件传输助手",
                message="测试好了",
                vscreen_client=fake,
                allowlist_path=allow,
                audit_dir=root / "audit",
                lock_dir=root / "locks",
                settle_s=0.0,
            )
            self.assertEqual(res["status"], "sent_and_audited")
            send_steps = [s for s in res["steps"] if s.get("step") == "tap_send_button"]
            self.assertEqual(len(send_steps), 1)
            self.assertEqual((send_steps[0]["x"], send_steps[0]["y"]), (1596, 2452))
            self.assertEqual(send_steps[0]["via"], "spots_green_pill")
            self.assertEqual(fake.calls[-1], ["done"])

    def test_retries_type_once_when_input_genuinely_empty_and_clears_stale_draft(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            allow = root / "allow.txt"
            allow.write_text("文件传输助手\n", encoding="utf-8")
            chat_screen = {
                "activity": "com.tencent.mm/.ui.chatting.ChattingUI",
                "width": 1680,
                "height": 2520,
                "image": "http://127.0.0.1:18765/v2/shot/vscreen_retry.jpg",
                "elements": [
                    {"text": "文件传输助手", "x": 838, "y": 53},
                    {"text": "可按住 转文字", "x": 792, "y": 2452},
                ],
            }
            empty_spots = {"ok": True, "code": "OK", "text": "S1 blob #4E4E4E (1622,2452) 68x64\n"}
            green_spots = {"ok": True, "code": "OK", "text": "S4 blob #18C56B (1596,2452) 120x80\n"}
            fake = _FakeVScreenClient(
                [
                    {"ok": True, "code": "OK", "screen": chat_screen},  # launch
                    green_spots,  # pre-type spots sees stale draft!
                    {"ok": True, "code": "OK", "screen": chat_screen},  # clear_chat_input (repeat 30 del)
                    empty_spots,  # verify stale draft cleared
                    {"ok": True, "code": "OK", "screen": chat_screen},  # attempt 1 type misses focus
                    empty_spots,  # live spots confirms box still empty
                    {"ok": True, "code": "OK", "screen": chat_screen},  # attempt 2 refocus + type succeeds
                    green_spots,  # live spots finds Send pill!
                    {"ok": True, "code": "OK", "screen": chat_screen},  # tap Send
                    {"ok": True, "code": "OK", "screen": chat_screen},  # wait 0.8s audit shot
                ]
            )
            res = send_wechat_via_vscreen(
                target_chat="文件传输助手",
                message="重试验证",
                vscreen_client=fake,
                allowlist_path=allow,
                audit_dir=root / "audit",
                lock_dir=root / "locks",
                settle_s=0.0,
            )
            self.assertEqual(res["status"], "sent_and_audited")
            step_names = [s.get("step") for s in res["steps"]]
            self.assertIn("clear_chat_input", step_names)
            self.assertIn("type_message_retry", step_names)
            self.assertIn("tap_send_button", step_names)
            self.assertEqual(fake.calls[-1], ["done"])

    def test_vscreen_client_signing_and_proof_verification(self):
        with tempfile.TemporaryDirectory() as tmp:
            env = Path(tmp) / "env"
            env.write_text("VSCREEN_URL=http://127.0.0.1:18765\nVSCREEN_TOKEN=avs_abc123_supersecret\n", encoding="utf-8")
            client = VScreenClient(env_file=env)
            headers, nonce = client._sign_headers("POST", "/v2/run", b'{"args":["status"]}')
            self.assertEqual(headers["X-VScreen-Key"], "abc123")
            # Valid proof succeeds
            k = hashlib.sha256(b"supersecret").hexdigest()
            raw = b'{"ok":true}'
            good_proof = hashlib.sha256(
                f"{k}\n{nonce}\nresp\n{hashlib.sha256(raw).hexdigest()}\n{k}".encode("utf-8")
            ).hexdigest()
            client._verify_proof(nonce, raw, good_proof)
            # Forged proof MUST raise GuardrailAbort
            with self.assertRaises(GuardrailAbort):
                client._verify_proof(nonce, raw, "0" * 64)

    def test_approval_hub_routes_vscreen_backend_cleanly(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = HubStore(root / "hub.db")
            env = root / "env"
            env.write_text("WECHAT_SENDER_BACKEND=vscreen\n", encoding="utf-8")
            item = DecisionItem(
                dedupe_key="vs-test-1",
                source="glasses_voice_compose",
                project="general",
                action_type="wechat_reply",
                target_chat="文件传输助手",
                summary="测试主号",
                draft_reply="你好测试",
                priority=1,
                tier="L2",
                risk="low",
            )
            store.upsert_items([item])
            row = store.get_decision(1)
            job, _ = store.create_job_if_absent(
                idempotency_key="vs-job-1",
                decision_id=1,
                decision_revision=1,
                executor="poki_wechat",
            )
            called = []

            def fake_vscreen_sender(**kwargs):
                called.append(kwargs)
                return {"status": "sent_and_audited", "backend": "agent_vscreen", "audit_screenshot": "/tmp/a.jpg"}

            class _NoopClient:
                active_channels = []
                def send_notification(self, *a, **kw):
                    return {"ok": True}

            from unittest.mock import patch
            with patch("approval_hub.send_wechat_via_vscreen", side_effect=fake_vscreen_sender):
                res, final_row = _run_poki_job(
                    store,
                    job=job,
                    updated_row=row,
                    client=_NoopClient(),
                    poki_device="vscreen:DEMO_TABLET",
                    env_file=env,
                )
            self.assertEqual(len(called), 1)
            self.assertEqual(called[0]["target_chat"], "文件传输助手")
            self.assertEqual(res["backend"], "agent_vscreen")
            self.assertEqual(final_row["execution_status"], "sent_poki")
            store.close()

    def test_auto_wakes_on_503_not_ready_and_resleeps_in_finally(self):
        import os
        import subprocess

        class _SleepingVScreenClient(_FakeVScreenClient):
            def __init__(self, script: list[dict]) -> None:
                super().__init__(script)
                self.awake = False

            def ensure_ready(self) -> dict:
                if not self.awake:
                    raise GuardrailAbort("Agent-VScreen NOT_READY (HTTP 503, aborted before send)")
                return {"ok": True, "app": "agent-vscreen", "version": "2.0.0", "ready": True, "blocking": []}

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            allow = root / "allow.txt"
            allow.write_text("文件传输助手\n", encoding="utf-8")
            script = root / "device-screen.sh"
            script.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
            os.chmod(script, 0o755)

            chat_screen = {
                "activity": "com.tencent.mm/.ui.chatting.ChattingUI",
                "width": 1680,
                "height": 2520,
                "image": "http://127.0.0.1:18765/v2/shot/vscreen_night.jpg",
                "elements": [
                    {"text": "文件传输助手", "x": 838, "y": 53},
                    {"text": "可按住 转文字", "x": 792, "y": 2452},
                ],
            }
            empty_spots = {"ok": True, "code": "OK", "text": "S1 blob #4E4E4E (1622,2452) 68x64\n"}
            green_spots = {"ok": True, "code": "OK", "text": "S4 blob #18C56B (1596,2452) 120x80\n"}
            fake = _SleepingVScreenClient(
                [
                    {"ok": True, "code": "OK", "screen": chat_screen},  # launch
                    empty_spots,  # pre-type spots
                    {"ok": True, "code": "OK", "screen": chat_screen},  # type
                    green_spots,  # live spots finds Send pill
                    {"ok": True, "code": "OK", "screen": chat_screen},  # tap Send
                    {"ok": True, "code": "OK", "screen": chat_screen},  # audit shot
                ]
            )
            power_calls: list[list[str]] = []

            def fake_runner(cmd, **kwargs):
                power_calls.append(list(cmd))
                if cmd[-1] == "on":
                    fake.awake = True
                elif cmd[-1] == "off":
                    fake.awake = False
                return subprocess.CompletedProcess(cmd, 0, stdout=f"ok {cmd[-1]}", stderr="")

            res = send_wechat_via_vscreen(
                target_chat="文件传输助手",
                message="凌晨测试",
                vscreen_client=fake,
                allowlist_path=allow,
                audit_dir=root / "audit",
                lock_dir=root / "locks",
                settle_s=0.0,
                wake_script=script,
                wake_runner=fake_runner,
            )
            self.assertEqual(res["status"], "sent_and_audited")
            self.assertTrue(res["auto_reslept"])
            self.assertEqual([c[-1] for c in power_calls], ["on", "off"])
            self.assertFalse(fake.awake)
            self.assertEqual(fake.calls[-1], ["done"])

    def test_auto_wake_resleeps_on_abort_and_daytime_never_toggles_screen(self):
        import os
        import subprocess

        class _SleepingAbortClient(_FakeVScreenClient):
            def __init__(self, script: list[dict], *, initially_awake: bool) -> None:
                super().__init__(script)
                self.awake = initially_awake

            def ensure_ready(self) -> dict:
                if not self.awake:
                    raise GuardrailAbort("Agent-VScreen NOT_READY (HTTP 503, aborted before send)")
                return {"ok": True, "app": "agent-vscreen", "version": "2.0.0", "ready": True, "blocking": []}

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            allow = root / "allow.txt"
            allow.write_text("文件传输助手\n", encoding="utf-8")
            script = root / "device-screen.sh"
            script.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
            os.chmod(script, 0o755)

            # Case A: Nighttime wake followed by APP_IN_USE abort MUST still re-sleep
            fake_night = _SleepingAbortClient(
                [{"ok": False, "code": "APP_IN_USE", "notes": []}], initially_awake=False
            )
            calls_a: list[str] = []

            def runner_a(cmd, **kwargs):
                calls_a.append(cmd[-1])
                if cmd[-1] == "on":
                    fake_night.awake = True
                elif cmd[-1] == "off":
                    fake_night.awake = False
                return subprocess.CompletedProcess(cmd, 0, stdout="ok", stderr="")

            with self.assertRaises(GuardrailAbort):
                send_wechat_via_vscreen(
                    target_chat="文件传输助手",
                    message="凌晨礼让测试",
                    vscreen_client=fake_night,
                    allowlist_path=allow,
                    audit_dir=root / "audit",
                    lock_dir=root / "locks",
                    settle_s=0.0,
                    wake_script=script,
                    wake_runner=runner_a,
                )
            self.assertEqual(calls_a, ["on", "off"])
            self.assertFalse(fake_night.awake)

            # Case B: Daytime already-awake send MUST NEVER call wake or off
            chat_screen = {
                "activity": "com.tencent.mm/.ui.chatting.ChattingUI",
                "width": 1680,
                "height": 2520,
                "elements": [{"text": "文件传输助手", "x": 838, "y": 53}],
            }
            fake_day = _SleepingAbortClient(
                [{"ok": True, "code": "OK", "screen": chat_screen}], initially_awake=True
            )
            calls_b: list[str] = []

            def runner_b(cmd, **kwargs):
                calls_b.append(cmd[-1])
                return subprocess.CompletedProcess(cmd, 0, stdout="ok", stderr="")

            res_day = send_wechat_via_vscreen(
                target_chat="文件传输助手",
                message="白天不熄屏",
                vscreen_client=fake_day,
                allowlist_path=allow,
                audit_dir=root / "audit",
                lock_dir=root / "locks",
                dry_run=True,
                settle_s=0.0,
                wake_script=script,
                wake_runner=runner_b,
            )
            self.assertEqual(res_day["status"], "dry_run_verified_header")
            self.assertEqual(calls_b, [])
            self.assertNotIn("auto_reslept", res_day)


if __name__ == "__main__":
    unittest.main()
