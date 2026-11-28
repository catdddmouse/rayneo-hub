"""Regression tests for Phase 0 Step 1: unified config, 7 bug fixes, DDL cache, TTL expiry, adapters & logging."""
from __future__ import annotations

from datetime import datetime, timedelta
import json
import os
from pathlib import Path
import sys
import tempfile
import threading
import unittest
from unittest.mock import patch
import urllib.error
import urllib.parse
import urllib.request

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from adapters import (
    MessageSenderAdapter,
    get_message_sender_adapter,
    list_message_sender_adapters,
    register_message_sender_adapter,
    resolve_active_message_backend,
)
from approval_hub import HubStore, _run_poki_job, reconcile_jobs
from hub_config import (
    clear_config_cache,
    get_core_hotwords,
    get_project_base_branches,
    get_project_display_names,
    get_project_paths,
    guess_project_id,
    resolve_project_from_text,
)
from hub_logging import log_event
from hub_server import create_hub_server, sign_action_token
from hub_store import reset_schema_init_cache
from triage_engine import DecisionItem
from voice_resolver import normalize_spoken_target


class TestPhase0Refactoring(unittest.TestCase):
    def test_bug1_voice_normalizer_preserves_chinese_person_names_with_numerals(self):
        # Ordinary Chinese names containing 一二三四五六七八九十 MUST NOT be corrupted into ASCII digits!
        for name in ("张三", "一帆", "小五", "周二", "十月", "大一", "四哥", "王九"):
            self.assertEqual(normalize_spoken_target(name), name)

        # Code prefixes (ASCII or configured homophones) STILL normalize cleanly
        prefixes = [{"canonical": "PROJ", "homophones": ["p\\s*r\\s*o\\s*j", "普罗杰"]}]
        self.assertEqual(normalize_spoken_target("普罗杰十一", code_prefixes=prefixes), "PROJ11")
        self.assertEqual(normalize_spoken_target("PROJ 零一", code_prefixes=prefixes), "PROJ01")
        self.assertEqual(normalize_spoken_target("proj twenty three", code_prefixes=prefixes), "PROJ23")
        self.assertEqual(normalize_spoken_target("ABC 七十二", code_prefixes=[]), "ABC72")

    def test_bug2_and_bug3_mobile_confirm_async_enqueue_and_413_guard_and_ddl_cache(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            db_path = root / "hub.db"
            outbox = root / "outbox.jsonl"
            env = root / "env"
            env.write_text("HUB_API_TOKEN=test-secret-123\n", encoding="utf-8")

            reset_schema_init_cache()
            init_count = 0
            orig_init = HubStore._init_schema

            def counting_init(self_store):
                nonlocal init_count
                init_count += 1
                return orig_init(self_store)

            with patch.object(HubStore, "_init_schema", counting_init):
                s1 = HubStore(db_path)
                s1.upsert_items(
                    [
                        DecisionItem(
                            "p0-async-1",
                            "glasses_voice_compose",
                            "general",
                            "wechat_reply",
                            "文件传输助手",
                            "异步确认测试",
                            "你好异步",
                            1,
                            "L2",
                            "low",
                        )
                    ]
                )
                # Move to awaiting_second_confirm so mobile confirm triggers execution
                s1.transition_status(1, expected_statuses=("pending",), new_status="awaiting_second_confirm", channel="voice")
                s1.close()

                # Opening HubStore multiple times on same DB file MUST NOT re-run DDL!
                for _ in range(4):
                    stmp = HubStore(db_path)
                    stmp.close()
                self.assertEqual(init_count, 1)

            # Bug #2: /v1/action/confirm forwards enqueue_execution -> returns immediately without blocking!
            enqueued: list[int] = []
            sync_called: list[dict] = []
            srv = create_hub_server(
                host="127.0.0.1",
                port=0,
                db_path=db_path,
                outbox_path=outbox,
                env_file=env,
                api_token="test-secret-123",
                poki_device="vscreen:TEST",
                poki_sender=lambda **kw: sync_called.append(kw) or {"status": "sent_and_audited"},
                enqueue_execution=lambda jid: enqueued.append(jid),
            )
            t = threading.Thread(target=srv.serve_forever, daemon=True)
            t.start()
            try:
                base = f"http://127.0.0.1:{srv.server_port}"
                tok = sign_action_token(
                    "test-secret-123",
                    decision_id=1,
                    revision=1,
                    action="confirm",
                    expected_status="awaiting_second_confirm",
                )
                req = urllib.request.Request(f"{base}/v1/action/confirm?token={tok}", data=b"", method="POST")
                with urllib.request.urlopen(req, timeout=5) as resp:
                    self.assertEqual(resp.status, 200)
                    body = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(body["record"]["dispatch"]["status"], "queued_async")
                self.assertEqual(len(enqueued), 1)
                self.assertEqual(len(sync_called), 0)

                # Bug #3b: /v1/action/set-project oversized body returns clean 413 instead of 500
                ptok = sign_action_token(
                    "test-secret-123",
                    decision_id=1,
                    revision=1,
                    action="set_project",
                    expected_status="awaiting_second_confirm",
                )
                big_req = urllib.request.Request(
                    f"{base}/v1/action/set-project?token={ptok}",
                    data=b"x" * 140000,
                    method="POST",
                )
                with self.assertRaises(urllib.error.HTTPError) as ctx:
                    urllib.request.urlopen(big_req, timeout=5)
                self.assertEqual(ctx.exception.code, 413)
            finally:
                srv.shutdown()
                srv.server_close()

    def test_bug5_stale_second_confirm_and_aged_l1_expire_automatically(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = HubStore(root / "hub.db")
            store.upsert_items(
                [
                    DecisionItem("exp-2c", "glasses_voice", "general", "wechat_reply", "文件传输助手", "旧预览", "hi", 1, "L2", "low"),
                    DecisionItem("exp-l1", "feishu_task", "general", "review_only", "飞书", "陈年L1", "body", 2, "L1", "low"),
                    DecisionItem("fresh-l2", "swato_client", "general", "wechat_reply", "文件传输助手", "新鲜L2", "hi", 1, "L2", "low"),
                ]
            )
            store.transition_status(1, expected_statuses=("pending",), new_status="awaiting_second_confirm", channel="voice")
            old_2c = (datetime.now() - timedelta(minutes=45)).isoformat(timespec="seconds")
            old_l1 = (datetime.now() - timedelta(days=10)).isoformat(timespec="seconds")
            with store._tx():
                store.conn.execute("UPDATE decisions SET updated_at = ? WHERE id = 1", (old_2c,))
                store.conn.execute("UPDATE decisions SET updated_at = ? WHERE id = 2", (old_l1,))
            store.set_kv("voice_preview_binding", json.dumps({"decision_id": 1, "revision": 1}))

            class _NoopNotifier:
                active_channels = []
                def send_notification(self, *a, **kw):
                    return {"ok": True}

            rec = reconcile_jobs(store, _NoopNotifier(), env_file=root / "noenv")
            self.assertEqual(rec["expired_stale"]["expired_confirm2"], [1])
            self.assertEqual(rec["expired_stale"]["expired_l1"], [2])
            self.assertEqual(store.get_decision(1)["status"], "dismissed")
            self.assertEqual(store.get_decision(1)["execution_status"], "expired_second_confirm")
            self.assertEqual(int(store.get_decision(1)["revision"]), 2)  # revision bumped -> invalidates old tokens!
            self.assertEqual(store.get_kv("voice_preview_binding", ""), "")
            self.assertEqual(store.get_decision(2)["status"], "dismissed")
            self.assertEqual(store.get_decision(2)["execution_status"], "expired_stale_l1")
            self.assertEqual(store.get_decision(3)["status"], "pending")
            store.close()

    def test_single_source_hub_config_isolation_and_custom_message_adapter(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            repo_dir = root / "demo-repo"
            repo_dir.mkdir()
            cfg_path = root / "projects.json"
            cfg_path.write_text(
                json.dumps(
                    {
                        "general_display_name": "Misc",
                        "core_hotwords": ["文件传输助手", "DemoBot"],
                        "projects": [
                            {
                                "id": "demo-api",
                                "display_name": "DemoAPI",
                                "path": str(repo_dir),
                                "base_branch": "develop",
                                "keywords": ["demo-api", "payment"],
                                "voice_aliases": ["demo"],
                                "hotwords": ["DemoAPI"],
                            }
                        ],
                    },
                    ensure_ascii=False,
                ),
                encoding="utf-8",
            )
            clear_config_cache()
            with patch.dict(os.environ, {"RAYNEO_PROJECTS_FILE": str(cfg_path)}):
                self.assertEqual(get_project_paths(), {"demo-api": str(repo_dir)})
                self.assertEqual(get_project_base_branches(), {"demo-api": "develop"})
                self.assertEqual(get_project_display_names()["demo-api"], "DemoAPI")
                self.assertEqual(guess_project_id("ops", "payment 500"), "demo-api")
                self.assertEqual(resolve_project_from_text("demo"), ("demo-api", str(repo_dir)))
                self.assertIn("DemoAPI", get_core_hotwords())
            clear_config_cache()

            # Bug #6: structured logger redacts tokens/secrets cleanly
            log_file = root / "events.jsonl"
            log_event(
                "warn",
                "test_comp",
                "sample_err",
                detail="leaked sk-1234567890abcdef and avs_kid_secret999",
                log_path=log_file,
            )
            line = json.loads(log_file.read_text(encoding="utf-8").strip())
            self.assertNotIn("sk-1234567890", line["detail"])
            self.assertNotIn("avs_kid_secret999", line["detail"])
            self.assertIn("[REDACTED]", line["detail"])

            # Bug #7: pluggable custom MessageSenderAdapter routes cleanly through _run_poki_job
            sent_calls: list[dict] = []

            class _CustomTelegramAdapter:
                name = "telegram_mock"
                sent_summary = "已通过自定义适配器发送"

                def resolve_device(self, explicit_device=None, env_file=None):
                    return "telegram_mock:bot1"

                def send(self, **kwargs):
                    sent_calls.append(kwargs)
                    return {"status": "sent_and_audited", "audit_screenshot": ""}

            self.assertIsInstance(_CustomTelegramAdapter(), MessageSenderAdapter)
            register_message_sender_adapter(_CustomTelegramAdapter())
            self.assertIn("telegram_mock", list_message_sender_adapters())
            self.assertEqual(resolve_active_message_backend("telegram_mock:bot1"), "telegram_mock")
            self.assertEqual(get_message_sender_adapter("telegram_mock:bot1").name, "telegram_mock")

            store = HubStore(root / "adapter.db")
            store.upsert_items(
                [DecisionItem("ad-1", "glasses_voice", "general", "wechat_reply", "文件传输助手", "s", "hello adapter", 1, "L2", "low")]
            )
            row = store.get_decision(1)
            job, _ = store.create_job_if_absent(idempotency_key="ad-job-1", decision_id=1, decision_revision=1, executor="poki_wechat")

            class _Noop:
                active_channels = []
                def send_notification(self, *a, **kw):
                    return {"ok": True}

            res, final_row = _run_poki_job(
                store,
                job=job,
                updated_row=row,
                client=_Noop(),
                poki_device="telegram_mock:bot1",
                env_file=root / "noenv",
            )
            self.assertEqual(len(sent_calls), 1)
            self.assertEqual(sent_calls[0]["message"], "hello adapter")
            self.assertEqual(final_row["execution_status"], "sent_poki")
            store.close()


if __name__ == "__main__":
    unittest.main()
