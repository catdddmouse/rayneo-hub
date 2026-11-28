"""Regression tests closing ALL 22 adversarial review findings (5 P0 + 14 P1 + 3 P2)."""
from __future__ import annotations

import http.server
import importlib.util
import json
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from approval_hub import (
    HubStore,
    _is_interactive_voice_event,
    action_cancel,
    action_confirm,
    action_read_full,
    deliver_pending_step2_pushes,
    execute_queued_job,
    format_glasses_digest,
    ingest_lifelog_text,
    parse_voice_command,
    poll_once,
    reconcile_jobs,
    sweep_expired_hud,
    sync_openrayneo_records,
    sync_to_glasses,
)
from notifier import HubNotifier
from openrayneo_client import OpenRayneoClient
from poki_wechat_sender import send_wechat_guarded
from t3_dispatcher import choose_model_route, classify_t3_task_mode, dispatch_t3_task, fetch_t3_thread_status
from tests.test_hub import FakeBridgeState, start_fake_servers
from tests.test_t3_and_antifatigue import FakeGlassesClient
from triage_engine import DecisionItem


class TestAdversarialClosure(unittest.TestCase):
    # --- P0-1: Cross-process exclusive Poki lock per device UDID ---
    def test_p0_1_poki_device_lock_serializes_concurrent_sends(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            allow = tmp_path / "allow.txt"
            allow.write_text("文件传输助手\n林晨\n", encoding="utf-8")
            audit = tmp_path / "audit"

            active = 0
            max_active = 0
            state_lock = threading.Lock()
            events: list[tuple[str, str]] = []

            def make_caller(target: str):
                def call_tool(tool: str, args: dict):
                    nonlocal active, max_active
                    if tool == "list_elements":
                        with state_lock:
                            active += 1
                            max_active = max(max_active, active)
                        time.sleep(0.05)
                        with state_lock:
                            active -= 1
                        return {
                            "elements": [
                                {"text": target, "frame": {"x": 120, "y": 54, "width": 140, "height": 24}},
                                {"text": "发送", "frame": {"x": 310, "y": 500, "width": 50, "height": 30}},
                            ]
                        }
                    events.append((target, tool))
                    return {"ok": True}
                return call_tool

            errors: list[Exception] = []

            def worker(target: str):
                try:
                    send_wechat_guarded(
                        device="SAME-IPHONE-UDID",
                        target_chat=target,
                        message=f"hi {target}",
                        call_tool=make_caller(target),
                        allowlist_path=allow,
                        audit_dir=audit,
                        lock_dir=tmp_path / "locks",
                    )
                except Exception as exc:
                    errors.append(exc)

            t1 = threading.Thread(target=worker, args=("文件传输助手",))
            t2 = threading.Thread(target=worker, args=("林晨",))
            t1.start()
            t2.start()
            t1.join()
            t2.join()
            self.assertEqual(errors, [])
            self.assertEqual(max_active, 1)
            # Every action of the first sender finishes before the second sender starts!
            targets_order = [t for t, _ in events]
            first = targets_order[0]
            first_end = max(i for i, t in enumerate(targets_order) if t == first)
            second_start = min(i for i, t in enumerate(targets_order) if t != first)
            self.assertLess(first_end, second_start)

    # --- P0-2 & P1-12 & P2-1: Negation-safe voice commands, write/read mode & inline model routing ---
    def test_p0_2_p1_12_p2_1_voice_negation_and_t3_mode_and_model_triggers(self):
        # P0-2: negations and quoted speech NEVER trigger confirm_send or approve!
        self.assertEqual(parse_voice_command("不要确认发送 7"), {"intent": "dismiss", "id": 7})
        self.assertEqual(parse_voice_command("不发 7"), {"intent": "dismiss", "id": 7})
        self.assertEqual(parse_voice_command("别确认发送 #7"), {"intent": "dismiss", "id": 7})
        self.assertEqual(
            parse_voice_command("给小王说确认发送 7"),
            {"intent": "compose_wechat", "target_spoken": "小王", "message": "确认发送 7"},
        )
        # P1-12: T3 dispatch beats summary keyword "汇总"
        self.assertEqual(
            parse_voice_command("派给T3汇总今天的进度"),
            {"intent": "create_t3_task", "instruction": "汇总今天的进度"},
        )
        # P1-12: negated write stays readonly_ops, explicit write becomes coding
        self.assertEqual(classify_t3_task_mode("不要修改，只看状态"), "readonly_ops")
        self.assertEqual(classify_t3_task_mode("把结果写入 README"), "coding")
        self.assertEqual(classify_t3_task_mode("更新一下部署脚本"), "coding")
        # P2-1: negated codex does NOT pick codex; adjacent CJK '用Codex查一下状态' DOES pick codex
        with tempfile.TemporaryDirectory() as tmp:
            env = Path(tmp) / "env"
            env.write_text("", encoding="utf-8")
            p1, m1, _ = choose_model_route("不用 codex，查看状态", env_file=env)
            self.assertEqual((p1, m1), ("antigravity", "gemini-3.8-flash"))
            p2, m2, _ = choose_model_route("用Codex查一下状态", env_file=env)
            self.assertEqual((p2, m2), ("codex", "gpt-6.2-sol"))

    # --- P0-3: Other voiceprint speaker rejected unless matching OPENRAYNEO_SELF_PERSON_ID ---
    def test_p0_3_voiceprint_requires_matching_self_person_id(self):
        with tempfile.TemporaryDirectory() as tmp:
            env = Path(tmp) / "env"
            env.write_text("OPENRAYNEO_SELF_PERSON_ID=user-self-001\n", encoding="utf-8")
            other_ev = {
                "sequence": 1,
                "text": "确认发送 1",
                "identityBasis": "voiceprint",
                "personId": "colleague-002",
                "replyTarget": {"path": "/v1/prompts/text", "sid": "p-1"},
            }
            self_ev = {**other_ev, "personId": "user-self-001"}
            unconfigured_env = Path(tmp) / "env_empty"
            unconfigured_env.write_text("", encoding="utf-8")
            self.assertFalse(_is_interactive_voice_event(other_ev, env_file=env))
            self.assertFalse(_is_interactive_voice_event(self_ev, env_file=unconfigured_env))
            self.assertTrue(_is_interactive_voice_event(self_ev, env_file=env))

    # --- P0-4: Strict per-(thread_id, run_id) T3 status & message isolation ---
    def test_p0_4_t3_cross_run_and_failed_run_never_cross_contaminate(self):
        # 1. Run 2 failed with no assistant msg -> MUST NOT return Run 1's assistant reply!
        payload_failed_r2 = {
            "thread": {
                "threadId": "th-sticky",
                "status": "failed",
                "latestRunId": "run:th-sticky:ordinal:2",
                "activeRunId": "",
                "link": "t3-thread://th-sticky",
                "pendingRequestCount": 0,
            },
            "messages": [
                {"role": "user", "runId": "run:th-sticky:ordinal:1", "text": "查状态"},
                {"role": "assistant", "runId": "run:th-sticky:ordinal:1", "text": "第一轮成功结论AAA"},
                {"role": "user", "runId": "run:th-sticky:ordinal:2", "text": "再查一次"},
            ],
        }
        st_r2 = fetch_t3_thread_status(
            "th-sticky",
            expected_run_id="run:th-sticky:ordinal:2",
            runner=lambda *a, **kw: subprocess.CompletedProcess(a[0], 0, json.dumps(payload_failed_r2), ""),
        )
        self.assertEqual(st_r2["state"], "failed")
        self.assertEqual(st_r2["summary"], "")
        self.assertEqual(st_r2["full_text"], "")

        # 2. Thread moved to Run 2 completed -> polling Run 1 MUST return Run 1's own reply (NEVER Run 2's)!
        payload_both_done = {
            "thread": {
                "threadId": "th-sticky",
                "status": "completed",
                "latestRunId": "run:th-sticky:ordinal:2",
                "activeRunId": "",
                "link": "t3-thread://th-sticky",
            },
            "messages": [
                {"role": "assistant", "runId": "run:th-sticky:ordinal:1", "text": "第一轮专属报告111"},
                {"role": "assistant", "runId": "run:th-sticky:ordinal:2", "text": "第二轮专属报告222"},
            ],
        }
        st_r1 = fetch_t3_thread_status(
            "th-sticky",
            expected_run_id="run:th-sticky:ordinal:1",
            runner=lambda *a, **kw: subprocess.CompletedProcess(a[0], 0, json.dumps(payload_both_done), ""),
        )
        self.assertEqual(st_r1["state"], "done")
        self.assertIn("第一轮专属报告111", st_r1["summary"])
        self.assertNotIn("第二轮专属报告222", st_r1["summary"])

        # 3. Run 1's message scrolled out of history -> unverified_run fallback, NEVER Run 2's text!
        payload_only_r2 = {
            "thread": {
                "threadId": "th-sticky",
                "status": "completed",
                "latestRunId": "run:th-sticky:ordinal:2",
                "activeRunId": "",
            },
            "messages": [
                {"role": "assistant", "runId": "run:th-sticky:ordinal:2", "text": "第二轮机密结果222"},
            ],
        }
        st_r1_gone = fetch_t3_thread_status(
            "th-sticky",
            expected_run_id="run:th-sticky:ordinal:1",
            runner=lambda *a, **kw: subprocess.CompletedProcess(a[0], 0, json.dumps(payload_only_r2), ""),
        )
        self.assertTrue(st_r1_gone.get("unverified_run"))
        self.assertIn("结果待核对", st_r1_gone["summary"])
        self.assertNotIn("第二轮机密结果222", st_r1_gone["summary"])

    # --- P0-5: Zero WeChat plaintext leak over remote ntfy/Webhook when PUSH_INCLUDE_DRAFT != 1 ---
    def test_p0_5_remote_push_and_poki_receipt_redact_wechat_plaintext(self):
        received_ntfy: list[dict] = []

        class NtfySpy(http.server.BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_POST(self):
                n = int(self.headers.get("Content-Length") or "0")
                received_ntfy.append(json.loads(self.rfile.read(n).decode("utf-8")))
                raw = b'{"id":"m1"}'
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

        srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), NtfySpy)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        try:
            with tempfile.TemporaryDirectory() as tmp:
                tmp_path = Path(tmp)
                env = tmp_path / "env"
                env.write_text(f"NTFY_URL=http://127.0.0.1:{srv.server_port}/rayneo-test\n", encoding="utf-8")
                store = HubStore(tmp_path / "hub.db")
                secret_snippet = "客户机密报价998877元"
                secret_draft = "明天下午两点合同打款888万"
                store.upsert_items([
                    DecisionItem("p05-1", "swato_client", "alpha-api", "wechat_reply", "文件传输助手", secret_snippet, secret_draft, 1, "L2", "low"),
                ])
                notifier = HubNotifier(env_file=env, probe_openrayneo=False)
                # 1. Digest sync
                sync_to_glasses(store, notifier, {"exists": True, "urgent_client_count": 1, "urgent_supplier_count": 0}, env_file=env)
                # 2. Step-1 + Step-2 Poki send (check glasses_client passed to poki_sender is NOT HubNotifier!)
                poki_glasses_seen: list[object] = []

                def fake_poki(**kw):
                    poki_glasses_seen.append(kw.get("glasses_client"))
                    if kw.get("glasses_client") is not None:
                        kw["glasses_client"].send_notification("✓ 微信已代发", f"对象:文件传输助手\n内容:{secret_draft}")
                    return {"sent": True, "audit_screenshot": "/tmp/a.png"}

                action_confirm(store, notifier, tmp_path / "out.jsonl", decision_id=1, poki_device="D1", channel="mobile_http", poki_sender=fake_poki, poki_caller_factory=lambda: None, env_file=env)
                action_confirm(store, notifier, tmp_path / "out.jsonl", decision_id=1, poki_device="D1", channel="mobile_http", poki_sender=fake_poki, poki_caller_factory=lambda: None, env_file=env)
                # 3. Lifelog ingest remote push
                ingest_lifelog_text(store, "客户密谈内容SecretMeetingXYZ需要明天回复", notifier=notifier, env_file=env)

                self.assertEqual(poki_glasses_seen, [None])
                self.assertGreaterEqual(len(received_ntfy), 3)
                blob = json.dumps(received_ntfy, ensure_ascii=False)
                self.assertNotIn(secret_snippet, blob)
                self.assertNotIn(secret_draft, blob)
                self.assertNotIn("SecretMeetingXYZ", blob)
                store.close()
        finally:
            srv.shutdown()
            srv.server_close()

    # --- P1-1, P1-2, P1-3, P1-8, P1-9, P1-14: Sticky lock, deleted thread, callback guard, full_text retry, UUIDv5 & same-endedAt sync ---
    def test_p1_sticky_atomic_claim_and_deleted_thread_and_callback_and_fulltext_and_records(self):
        state = FakeBridgeState()
        b_srv, l_srv = start_fake_servers(state)
        try:
            with tempfile.TemporaryDirectory() as tmp:
                tmp_path = Path(tmp)
                store = HubStore(tmp_path / "hub.db")
                client = OpenRayneoClient(base_url=f"http://127.0.0.1:{b_srv.server_port}", token=state.token)
                env = tmp_path / "env"
                env.write_text("", encoding="utf-8")

                # P1-1: atomic sticky claim lets ONLY ONE starting job claim the sticky thread!
                store.record_sticky_ops_thread("beta-client", "th-sticky-1", model_sig="antigravity/gemini-3.8-flash|thought_level=medium", busy_job_id=0)
                store.upsert_items([
                    DecisionItem("s1", "glasses_voice", "beta-client", "t3_task", "T3", "查进度1", "查看最新状态1", 1, "L2", "low"),
                    DecisionItem("s2", "glasses_voice", "beta-client", "t3_task", "T3", "查进度2", "查看最新状态2", 1, "L2", "low"),
                ])
                j1, _ = store.create_job_if_absent(idempotency_key="j1:1:t3", decision_id=1, decision_revision=1, executor="t3_code")
                j2, _ = store.create_job_if_absent(idempotency_key="j2:1:t3", decision_id=2, decision_revision=1, executor="t3_code")
                c1 = store.atomic_claim_sticky_ops_thread("beta-client", int(j1["id"]), expected_model="antigravity/gemini-3.8-flash|thought_level=medium")
                c2 = store.atomic_claim_sticky_ops_thread("beta-client", int(j2["id"]), expected_model="antigravity/gemini-3.8-flash|thought_level=medium")
                self.assertEqual(c1, "th-sticky-1")
                self.assertEqual(c2, "")
                # P2-1: option change invalidates sticky model_sig reuse
                store.release_sticky_ops_thread("beta-client", int(j1["id"]))
                self.assertEqual(
                    store.atomic_claim_sticky_ops_thread("beta-client", int(j2["id"]), expected_model="antigravity/gemini-3.8-flash|thought_level=high"),
                    "",
                )

                # P1-1: thread send non-404 error returns outcome_unknown (does NOT spawn duplicate thread!)
                res_ambig = dispatch_t3_task(
                    project="beta-client",
                    summary="查状态",
                    instruction="查一下进度",
                    reuse_thread_id="th-sticky-1",
                    env_file=env,
                    runner=lambda *a, **kw: subprocess.CompletedProcess(a[0], 1, "", "socket timeout"),
                )
                self.assertEqual(res_ambig["status"], "outcome_unknown")

                # P1-1: deleted thread converges job to failed instead of looping running forever
                store.update_job(int(j1["id"]), state="running", external_ref="th-deleted")
                st_del = fetch_t3_thread_status(
                    "th-deleted",
                    runner=lambda *a, **kw: subprocess.CompletedProcess(a[0], 1, "", "Thread not found: th-deleted"),
                )
                self.assertTrue(st_del["ok"])
                self.assertEqual(st_del["state"], "failed")
                self.assertTrue(st_del.get("not_found"))

                # P1-2: stale waiting_input claim rejected once job moved to done!
                store.update_job(int(j2["id"]), state="done", external_ref="th-done-2")
                j2_now = store.get_job(int(j2["id"]))
                self.assertFalse(
                    store.atomic_claim_job_callback(
                        int(j2["id"]),
                        "waiting_input:1",
                        expected_state="waiting_input",
                        expected_version=int(j2_now["version"]) - 1,
                        expected_attention_seq=1,
                    )
                )

                # P1-3 & P1-8: long full_text survives failed notification retry AND writes valid UUIDv5 derived back to strict FakeBridge!
                long_report = "完整长文分析：" + ("明细条目内容。" * 50)
                self.assertGreater(len(long_report), 300)
                store.upsert_items([
                    DecisionItem(
                        "long-job", "lifelog_openrayneo", "beta-client", "t3_task", "T3", "长文任务", "查一下状态", 1, "L2", "low",
                        source_ref={"record_id": "rec-u1", "source_revision": 2},
                    )
                ])
                j3, _ = store.create_job_if_absent(
                    idempotency_key="j3:1:t3",
                    decision_id=3,
                    decision_revision=1,
                    executor="t3_code",
                    derived_state="pending",
                )
                store.update_job(int(j3["id"]), state="running", external_ref="th-long")

                class FailingNotifier:
                    def send_notification(self, *a, **kw):
                        return {"ok": False}

                class OkNotifier:
                    def __init__(self):
                        self.sent = []

                    def send_notification(self, title, body, **kw):
                        self.sent.append((title, body))
                        return {"ok": True, "sent_channels": ["ntfy"]}

                # Mark j1/j2 closed so only j3 participates in the P1-3 callback retry assertion below
                store.update_job(int(j1["id"]), state="failed", callback_sent_state="failed")
                store.update_job(int(j2["id"]), state="done", callback_sent_state="done")

                # First reconcile: all channels (remote + HUD) fail -> transitions to done & caches 300+ char full_text, callback stays unsent!
                r_fail = reconcile_jobs(
                    store,
                    FailingNotifier(),
                    status_fetcher=lambda tid, **kw: {"ok": True, "state": "done", "summary": "简短8字摘要", "full_text": long_report},
                    openrayneo_client=None,
                    env_file=env,
                )
                self.assertEqual(len(r_fail["callbacks_sent"]), 0)

                # Second reconcile: retries callback on terminal job + writes UUIDv5 derived to strict FakeBridge -> MUST preserve full 300+ char readable_doc!
                ok_n = OkNotifier()
                r_ok = reconcile_jobs(store, ok_n, status_fetcher=lambda tid, **kw: {"ok": False}, openrayneo_client=client, env_file=env)
                self.assertEqual(len(r_ok["callbacks_sent"]), 1)
                self.assertEqual(len(r_ok["derived_written"]), 1)
                uuid.UUID(r_ok["derived_written"][0]["derived_id"])
                self.assertEqual(state.derived_posts[0]["revision"], 1)
                doc = store.get_readable_doc(3, status_fetcher=None)
                self.assertIsNotNone(doc)
                self.assertGreater(len(doc["text"]), 300)
                self.assertIn("完整长文分析", doc["text"])

                # P1-9 & P1-14: same endedAt r2 clears candidate -> superseded_source; r3 restores candidate -> pending!
                state.records = [{"id": "rec-same-end", "revision": 1, "endedAt": 1700000000000, "title": "周会", "summary": "明天排查 alpha 网关500报错"}]
                sr1 = sync_openrayneo_records(store, client, env_file=env)
                self.assertEqual(sr1["records_processed"], 1)
                self.assertEqual(sr1["newly_queued"], 1)
                rec_rows = [r for r in store.list_pending(limit=20) if "rec-same-end" in (r.get("source_ref") or "")]
                self.assertEqual(len(rec_rows), 1)
                rec_did = int(rec_rows[0]["id"])

                # r2: SAME endedAt, empty body -> MUST still be fetched and supersede rec_did!
                state.records = [{"id": "rec-same-end", "revision": 2, "endedAt": 1700000000000, "title": "周会", "summary": ""}]
                sr2 = sync_openrayneo_records(store, client, env_file=env)
                self.assertEqual(sr2["records_processed"], 1)
                self.assertEqual(store.get_decision(rec_did)["status"], "superseded_source")

                # r3: SAME endedAt, re-introduces the bullet -> MUST restore back to pending with revision bumped!
                state.records = [{"id": "rec-same-end", "revision": 3, "endedAt": 1700000000000, "title": "周会", "summary": "明天排查 alpha 网关500报错"}]
                sr3 = sync_openrayneo_records(store, client, env_file=env)
                self.assertEqual(sr3["records_processed"], 1)
                restored = store.get_decision(rec_did)
                self.assertEqual(restored["status"], "pending")
                self.assertGreaterEqual(int(restored["revision"]), 3)
                store.close()
        finally:
            b_srv.shutdown()
            b_srv.server_close()
            l_srv.shutdown()
            l_srv.server_close()

    # --- P1-4, P1-5, P1-7, P1-10, P1-11, P1-13, P2-2, P2-3 ---
    def test_p1_hud_sweep_step2_atomic_epoch_guard_direct_cap_and_cancel_conflict(self):
        state = FakeBridgeState()
        b_srv, l_srv = start_fake_servers(state)
        try:
            with tempfile.TemporaryDirectory() as tmp:
                tmp_path = Path(tmp)
                store = HubStore(tmp_path / "hub.db")
                client = OpenRayneoClient(base_url=f"http://127.0.0.1:{b_srv.server_port}", token=state.token)

                # P1-4: short-lived CLI HUD persisted in kv["hud_auto_stop"] is swept by watcher!
                hud = client.show_hud_overlay("标题", "内容", duration_s=0.05)
                self.assertTrue(hud["sent"])
                store.set_kv("hud_auto_stop", json.dumps({"sid": hud["sid"], "stop_at": time.time() - 1.0}))
                stopped = sweep_expired_hud(store, client)
                self.assertTrue(stopped)
                self.assertGreaterEqual(state.captions_stopped, 1)

                # P1-7: list_local_todos() error does NOT skip voice polling on the same tick!
                class BrokenTodoClient(FakeGlassesClient):
                    def list_local_todos(self):
                        raise RuntimeError("bridge todo endpoint 500")

                bc = BrokenTodoClient()
                store.upsert_items([
                    DecisionItem("t-err", "swato_client", "alpha-api", "wechat_reply", "文件传输助手", "测试", "hi", 1, "L2", "low"),
                ])
                store.attach_glasses_todo(1, "9001")
                bc.events.append({
                    "sequence": 1,
                    "text": "小雷",
                    "identityBasis": "native_wake_self",
                    "replyTarget": {"path": "/v1/assistant/native/reply", "wakeID": "w-broken-todo"},
                })
                p_res = poll_once(store, bc, tmp_path / "out.jsonl", check_todos=True)
                self.assertEqual(p_res["voice_handled"][0]["intent"], "ping")

                # P1-10: Step-2 push atomic claim prevents double-send AND old-rev clear cannot delete new-rev row!
                store.enqueue_step2_push(decision_id=1, decision_revision=2, expected_status="awaiting_second_confirm", title="t", body="b")
                tok1 = store.atomic_claim_step2_push(1, 2)
                tok2 = store.atomic_claim_step2_push(1, 2)
                self.assertTrue(bool(tok1))
                self.assertEqual(tok2, "")
                # Newer revision overwrites pending push; old rev/token clear MUST NOT delete it!
                store.enqueue_step2_push(decision_id=1, decision_revision=3, expected_status="awaiting_second_confirm", title="t3", body="b3")
                store.clear_step2_push(1, decision_revision=2, claim_token=tok1)
                self.assertEqual(len(store.list_pending_step2_pushes()), 1)
                self.assertEqual(store.list_pending_step2_pushes()[0]["decision_revision"], 3)

                # P1-11: lagging old-epoch voice event is STRICTLY REJECTED (cannot advance cursor OR approve!)
                store.switch_agent_epoch("ep2")
                self.assertFalse(store.claim_voice_event("ep1", 150, cursor=150))
                self.assertEqual(store.get_kv("agent_cursor"), "0")
                self.assertEqual(store.advance_cursor_if_epoch("ep1", 150), 0)
                self.assertTrue(store.claim_voice_event("ep2", 1, cursor=1))
                self.assertEqual(store.get_kv("agent_cursor"), "1")

                # P1-13: Direct-glasses concurrent sync strictly respects daily_cap & avoids duplicate todos!
                store2 = HubStore(tmp_path / "hub2.db")
                store2.upsert_items([
                    DecisionItem("d1", "swato_client", "alpha-api", "wechat_reply", "文件传输助手", "s1", "b1", 1, "L2", "low"),
                    DecisionItem("d2", "swato_client", "alpha-api", "wechat_reply", "文件传输助手", "s2", "b2", 1, "L2", "low"),
                ])
                r_dir = sync_to_glasses(store2, client, {"exists": True}, max_todos=5, daily_cap=1)
                self.assertEqual(len(r_dir["pushed_todos"]), 1)
                self.assertEqual(store2.daily_push_count(), 1)
                r_dir2 = sync_to_glasses(store2, client, {"exists": True}, max_todos=5, daily_cap=1)
                self.assertEqual(len(r_dir2["pushed_todos"]), 0)
                store2.close()

                # P2-3: action_cancel with mismatched expected_status returns stale_state!
                store.transition_status(1, ("pending",), "awaiting_second_confirm", "mac_hotkey", expected_revision=1)
                c_res = action_cancel(store, decision_id=1, expected_status="pending")
                self.assertEqual(c_res["status"], "stale_state")
                self.assertEqual(store.get_decision(1)["status"], "awaiting_second_confirm")

                # P1-5: voice read_full retries once on transient 409 and succeeds
                store.save_readable_doc("测试长文", "第一段\n第二段", decision_id=1)

                class FlakyTeleprompterClient(FakeGlassesClient):
                    def __init__(self):
                        super().__init__()
                        self.tp_calls = 0

                    def stop_native_capture(self, ev):
                        return {"stopped": True}

                    def open_teleprompter_reader(self, title, text, **kw):
                        self.tp_calls += 1
                        if self.tp_calls == 1:
                            raise RuntimeError("HTTP 409: assistant_settling")
                        return {"sent": True, "channel": "teleprompter"}

                ftc = FlakyTeleprompterClient()
                ftc.epoch = "ep-tp"
                ftc.events.append({
                    "sequence": 1,
                    "text": "看全文",
                    "identityBasis": "native_wake_self",
                    "replyTarget": {"path": "/v1/assistant/native/reply", "wakeID": "w-read"},
                })
                store.switch_agent_epoch("ep-tp")
                rf = poll_once(store, ftc, tmp_path / "out.jsonl", check_todos=False)
                self.assertEqual(rf["voice_handled"][0]["intent"], "read_full")
                self.assertTrue(rf["voice_handled"][0]["ok"])
                self.assertEqual(ftc.tp_calls, 2)
                store.close()
        finally:
            b_srv.shutdown()
            b_srv.server_close()
            l_srv.shutdown()
            l_srv.server_close()

    # --- P2-2: Hotword sync revision monotonically exceeds existing archive files ---
    def test_p2_2_hotword_sync_monotonic_rev_and_unique_temp(self):
        spec = importlib.util.spec_from_file_location(
            "sync_asr_hotwords_p22",
            Path(__file__).resolve().parent.parent / "sync-asr-hotwords.py",
        )
        assert spec and spec.loader
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        with tempfile.TemporaryDirectory() as tmp:
            pdir = Path(tmp)
            active = pdir / "active.json"
            active.write_text(json.dumps({"id": "prompts-v1-r5", "version": 1, "revision": 5}), encoding="utf-8")
            # Simulate an orphan archive revision-7.json left behind by an interrupted previous write!
            (pdir / "revision-7.json").write_text("{}", encoding="utf-8")
            orig_dir, orig_active = mod.OPENRAYNEO_PROFILES_DIR, mod.ACTIVE_PROFILE
            mod.OPENRAYNEO_PROFILES_DIR, mod.ACTIVE_PROFILE = pdir, active
            try:
                rc = mod.main()
                self.assertEqual(rc, 0)
                self.assertTrue((pdir / "revision-5.json").exists())
                self.assertTrue((pdir / "revision-8.json").exists())
                self.assertEqual(json.loads(active.read_text(encoding="utf-8"))["revision"], 8)
            finally:
                mod.OPENRAYNEO_PROFILES_DIR, mod.ACTIVE_PROFILE = orig_dir, orig_active

    # --- Round-2 GPT Adversarial Closure Tests (all 17 remaining edge cases) ---
    def test_round2_p0_and_p1_and_p2_hardening(self):
        # 1. P0-2: questions, leading negation, nested speech, real spoken stutters & shorthand
        self.assertEqual(parse_voice_command("确认发送 7？")["intent"], "unknown")
        self.assertEqual(parse_voice_command("不要给小王说周五见")["intent"], "unknown")
        self.assertEqual(parse_voice_command("先别发 7"), {"intent": "dismiss", "id": 7})
        self.assertEqual(
            parse_voice_command("给小王说，派给T3汇总今天的进度"),
            {"intent": "compose_wechat", "target_spoken": "小王", "message": "派给T3汇总今天的进度"},
        )
        self.assertEqual(
            parse_voice_command("给文给文件传输助手发测试封板。"),
            {"intent": "compose_wechat", "target_spoken": "文件传输助手", "message": "测试封板"},
        )
        self.assertEqual(
            parse_voice_command("给文件传输助手发测试封板"),
            {"intent": "compose_wechat", "target_spoken": "文件传输助手", "message": "测试封板"},
        )
        self.assertEqual(parse_voice_command("今天还有什么待拍板？")["intent"], "summary")

        # 2. P0-3: real Bridge source='NATIVE'/'REALTIME' accepted, 'ALWAYS_ON_TEST' & unknown sources rejected; manual requires self personId
        with tempfile.TemporaryDirectory() as tmp:
            env = Path(tmp) / "env"
            env.write_text("OPENRAYNEO_SELF_PERSON_ID=user-self-1\n", encoding="utf-8")
            self.assertTrue(_is_interactive_voice_event(
                {"source": "NATIVE", "identityBasis": "native_wake_self", "replyTarget": {"path": "/v1/assistant/native/reply", "wakeID": "w-real"}},
                env_file=env,
            ))
            self.assertTrue(_is_interactive_voice_event(
                {"source": "REALTIME", "identityBasis": "channel1_default_self", "replyTarget": {"path": "/v1/prompts/text", "sid": "p-real"}},
                env_file=env,
            ))
            self.assertFalse(_is_interactive_voice_event(
                {"source": "ALWAYS_ON_TEST", "identityBasis": "channel1_default_self", "replyTarget": {"path": "/v1/prompts/text", "sid": "p-lifelog"}},
                env_file=env,
            ))
            self.assertFalse(_is_interactive_voice_event(
                {"identityBasis": "manual", "personId": "other-2", "replyTarget": {"path": "/v1/assistant/native/reply", "wakeID": "w1"}},
                env_file=env,
            ))
            self.assertTrue(_is_interactive_voice_event(
                {"identityBasis": "manual", "personId": "user-self-1", "replyTarget": {"path": "/v1/assistant/native/reply", "wakeID": "w1"}},
                env_file=env,
            ))
            self.assertFalse(_is_interactive_voice_event(
                {"source": "external_webhook", "identityBasis": "native_wake_self", "replyTarget": {"path": "/v1/assistant/native/reply", "wakeID": "w1"}},
                env_file=env,
            ))

            # 3. P1-12 & P2-1: clause negation + 改为 write verb + spaced model negation
            self.assertEqual(classify_t3_task_mode("不要部署，只看状态"), "readonly_ops")
            self.assertEqual(classify_t3_task_mode("看一下状态，然后把配置改为蓝色"), "coding")
            p_neg, m_neg, _ = choose_model_route("不要 用 Codex 查一下状态", env_file=env)
            self.assertEqual((p_neg, m_neg), ("antigravity", "gemini-3.8-flash"))

            # 4. P1-1: generic 'file not found' does NOT trigger thread deletion or fallback
            st_gen = fetch_t3_thread_status(
                "th-ok",
                runner=lambda *a, **kw: subprocess.CompletedProcess(a[0], 1, "", "config file not found"),
            )
            self.assertFalse(st_gen["ok"])
            self.assertEqual(st_gen["state"], "running")

            # 5. P0-4: missing run_id on multi-turn thread -> outcome_unknown + NO done callback + NO foreign text!
            multi_payload = {
                "thread": {"threadId": "th-multi", "status": "completed", "latestRunId": "run:th-multi:ordinal:2", "activeRunId": ""},
                "messages": [
                    {"role": "assistant", "runId": "run:th-multi:ordinal:1", "text": "旧轮1"},
                    {"role": "assistant", "runId": "run:th-multi:ordinal:2", "text": "新轮机密2"},
                ],
            }
            st_miss = fetch_t3_thread_status(
                "th-multi",
                expected_run_id="",
                runner=lambda *a, **kw: subprocess.CompletedProcess(a[0], 0, json.dumps(multi_payload), ""),
            )
            self.assertTrue(st_miss.get("unverified_run"))
            self.assertEqual(st_miss["state"], "outcome_unknown")
            self.assertNotIn("新轮机密2", st_miss["summary"])

            # 6. P1-10: concurrent schema migration from 6212bc2 old DB -> ZERO duplicate column errors!
            old_db = Path(tmp) / "legacy.db"
            raw_conn = sqlite3.connect(str(old_db))
            raw_conn.executescript("""
                CREATE TABLE kv (k TEXT PRIMARY KEY, v TEXT NOT NULL);
                CREATE TABLE decisions (
                    id INTEGER PRIMARY KEY AUTOINCREMENT, dedupe_key TEXT NOT NULL UNIQUE,
                    source TEXT NOT NULL, project TEXT NOT NULL, action_type TEXT NOT NULL,
                    target_chat TEXT NOT NULL, summary TEXT NOT NULL, draft_reply TEXT NOT NULL,
                    priority INTEGER NOT NULL DEFAULT 2, risk TEXT NOT NULL DEFAULT 'medium',
                    status TEXT NOT NULL DEFAULT 'pending', glasses_todo_id TEXT,
                    decision_channel TEXT, created_at TEXT NOT NULL, updated_at TEXT NOT NULL
                );
                CREATE TABLE jobs (
                    id INTEGER PRIMARY KEY AUTOINCREMENT, idempotency_key TEXT NOT NULL UNIQUE,
                    decision_id INTEGER NOT NULL, decision_revision INTEGER NOT NULL,
                    executor TEXT NOT NULL, state TEXT NOT NULL, external_ref TEXT NOT NULL DEFAULT '',
                    external_url TEXT NOT NULL DEFAULT '', result_summary TEXT NOT NULL DEFAULT '',
                    error_text TEXT NOT NULL DEFAULT '', callback_sent_state TEXT NOT NULL DEFAULT '',
                    attempts INTEGER NOT NULL DEFAULT 0, created_at TEXT NOT NULL, updated_at TEXT NOT NULL
                );
                CREATE TABLE pending_step2_pushes (
                    decision_id INTEGER PRIMARY KEY, decision_revision INTEGER NOT NULL,
                    expected_status TEXT NOT NULL, title TEXT NOT NULL, body TEXT NOT NULL,
                    urgent INTEGER NOT NULL DEFAULT 1, attempts INTEGER NOT NULL DEFAULT 0,
                    created_at TEXT NOT NULL, updated_at TEXT NOT NULL
                );
            """)
            raw_conn.commit()
            raw_conn.close()

            mig_errors: list[Exception] = []
            barrier = threading.Barrier(2)

            def open_migrating():
                try:
                    barrier.wait()
                    st = HubStore(old_db)
                    st.close()
                except Exception as exc:
                    mig_errors.append(exc)

            t1 = threading.Thread(target=open_migrating)
            t2 = threading.Thread(target=open_migrating)
            t1.start(); t2.start(); t1.join(); t2.join()
            self.assertEqual(mig_errors, [])

            # 7. P0-5: reconcile_jobs & Step-2 retry dynamically redact remote ntfy payload when PUSH_INCLUDE_DRAFT!=1!
            ntfy_captured: list[dict] = []

            class NtfySpy2(http.server.BaseHTTPRequestHandler):
                def log_message(self, *args):
                    pass

                def do_POST(self):
                    n = int(self.headers.get("Content-Length") or "0")
                    ntfy_captured.append(json.loads(self.rfile.read(n).decode("utf-8")))
                    raw = b'{"id":"ok"}'
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(raw)))
                    self.end_headers()
                    self.wfile.write(raw)

            nsrv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), NtfySpy2)
            threading.Thread(target=nsrv.serve_forever, daemon=True).start()
            try:
                env_n = Path(tmp) / "env_n"
                env_n.write_text(f"NTFY_URL=http://127.0.0.1:{nsrv.server_port}/test-r2\n", encoding="utf-8")
                s_n = HubStore(Path(tmp) / "n.db")
                s_n.upsert_items([
                    DecisionItem("r2-t3", "swato_supplier", "alpha-api", "t3_task", "T3", "机密T3摘要AAA", "排查机密问题", 1, "L2", "low"),
                    DecisionItem("r2-wc", "swato_client", "alpha-api", "wechat_reply", "文件传输助手", "客户密语BBB", "旧缓存明文CCC", 1, "L2", "low"),
                ])
                j_n, _ = s_n.create_job_if_absent(idempotency_key="r2:1:t3", decision_id=1, decision_revision=1, executor="t3_code")
                s_n.update_job(int(j_n["id"]), state="running", external_ref="th-r2-n")
                # Pre-insert stale Step-2 row containing old plaintext body to verify dynamic redaction on retry!
                s_n.transition_status(2, ("pending",), "awaiting_second_confirm", "mobile_http", expected_revision=1)
                s_n.enqueue_step2_push(decision_id=2, decision_revision=1, expected_status="awaiting_second_confirm", title="old", body="旧缓存明文CCC")
                hn = HubNotifier(env_file=env_n, probe_openrayneo=False)
                reconcile_jobs(
                    s_n, hn,
                    status_fetcher=lambda tid, **kw: {"ok": True, "state": "done", "summary": "机密结果DDD", "full_text": "机密结果DDD完整内容"},
                    env_file=env_n,
                )
                blob_n = json.dumps(ntfy_captured, ensure_ascii=False)
                self.assertGreaterEqual(len(ntfy_captured), 2)
                for secret_txt in ("机密T3摘要AAA", "机密结果DDD", "旧缓存明文CCC", "客户密语BBB"):
                    self.assertNotIn(secret_txt, blob_n)
                s_n.close()
            finally:
                nsrv.shutdown()
                nsrv.server_close()

            # 8. P1-3, P1-2, P1-4, P1-5, P1-7, P1-13, P1-14:
            s3 = HubStore(Path(tmp) / "r2_misc.db")
            # P1-3: version-guarded readable_doc prevents older job_version from overwriting newer done text!
            s3.save_readable_doc("done", "最终完成全文", decision_id=10, job_id=5, job_version=3)
            self.assertFalse(s3.save_readable_doc("wait", "迟到等待正文", decision_id=10, job_id=5, job_version=2))
            self.assertEqual(s3.get_readable_doc(10, status_fetcher=None)["text"], "最终完成全文")

            # P1-4: sweep_expired_hud retains KV when stop fails and protects concurrently refreshed gen!
            s3.set_kv("hud_auto_stop", json.dumps({"sid": "cap-1", "gen": "g1", "stop_at": time.time() - 5.0}))

            class FailingStopClient:
                def stop_caption_sid(self, sid: str):
                    return {"stopped": False, "status": 500}

            self.assertFalse(sweep_expired_hud(s3, FailingStopClient()))
            self.assertNotEqual(s3.get_kv("hud_auto_stop", ""), "")

            # P1-5 & P1-7: user cancel 409 NOT retried; enqueue_read_full offloads without blocking
            s3.save_readable_doc("doc", "hello world", decision_id=1)

            class CancelTeleprompterClient(FakeGlassesClient):
                def __init__(self):
                    super().__init__()
                    self.tp_calls = 0

                def stop_native_capture(self, ev):
                    return {"stopped": True}

                def open_teleprompter_reader(self, title, text, **kw):
                    self.tp_calls += 1
                    raise RuntimeError("HTTP 409: Glasses cancelled script transfer")

            ctc = CancelTeleprompterClient()
            ctc.epoch = "ep-cancel"
            ctc.events.append({
                "sequence": 1, "text": "看全文", "identityBasis": "native_wake_self",
                "replyTarget": {"path": "/v1/assistant/native/reply", "wakeID": "w-c1"},
            })
            s3.switch_agent_epoch("ep-cancel")
            poll_once(s3, ctc, Path(tmp) / "out.jsonl", check_todos=False)
            self.assertEqual(ctc.tp_calls, 1)  # Must NOT retry user-cancelled 409!

            # P1-7 async queue offload
            queued_reads: list[tuple] = []
            ctc.events.append({
                "sequence": 2, "text": "看全文", "identityBasis": "native_wake_self",
                "replyTarget": {"path": "/v1/assistant/native/reply", "wakeID": "w-c2"},
            })
            rf_q = poll_once(s3, ctc, Path(tmp) / "out.jsonl", check_todos=False, enqueue_read_full=lambda ev, did: queued_reads.append((ev, did)))
            self.assertTrue(rf_q["voice_handled"][0].get("queued"))
            self.assertEqual(len(queued_reads), 1)

            # P1-13: readBack=False / outcome_unknown consumes quota & is NOT counted as pushed_todos!
            class UncertainTodoClient(FakeGlassesClient):
                def add_todo(self, title: str, important: bool = False, *, request_id: str | None = None):
                    self.last_req_id = request_id
                    return {"eventID": 777, "status": "outcome_unknown", "readBack": False}

            utc = UncertainTodoClient()
            s3.upsert_items([DecisionItem("u-1", "swato_client", "alpha-api", "wechat_reply", "文件传输助手", "s", "b", 1, "L2", "low")])
            r_unc = sync_to_glasses(s3, utc, {"exists": True}, max_todos=5, daily_cap=5)
            self.assertEqual(r_unc["pushed_todos"], [])
            self.assertEqual(s3.daily_push_count(), 1)
            self.assertTrue(str(utc.last_req_id or "").startswith("hub-todo-"))
            self.assertEqual(s3.get_decision(1)["execution_note"], "todo_outcome_unknown")

            # P1-14: superseded_source clears glasses_todo_id -> restored r3 CAN be pushed again!
            s4 = HubStore(Path(tmp) / "r2_p114.db")
            it_a = DecisionItem("rec-a", "lifelog_openrayneo", "alpha-api", "t3_task", "T3", "排查A", "排查A", 1, "L2", "low", source_ref={"record_id": "r14", "source_revision": 1})
            s4.sync_record_revision("r14", 1, [it_a])
            fc14 = FakeGlassesClient()
            sync_to_glasses(s4, fc14, {"exists": True}, daily_cap=5)
            self.assertIsNotNone(s4.get_decision(1)["glasses_todo_id"])
            s4.sync_record_revision("r14", 2, [])
            self.assertEqual(s4.get_decision(1)["status"], "superseded_source")
            self.assertIsNone(s4.get_decision(1)["glasses_todo_id"])
            it_a3 = DecisionItem("rec-a", "lifelog_openrayneo", "alpha-api", "t3_task", "T3", "排查A", "排查A", 1, "L2", "low", source_ref={"record_id": "r14", "source_revision": 3})
            s4.sync_record_revision("r14", 3, [it_a3])
            self.assertEqual(s4.get_decision(1)["status"], "pending")
            self.assertIsNone(s4.get_decision(1)["glasses_todo_id"])
            res_repush = sync_to_glasses(s4, fc14, {"exists": True}, daily_cap=5)
            self.assertEqual(len(res_repush["pushed_todos"]), 1)

            # P0-1: unique UUID screenshot filenames + fixed lock_dir across name vs UDID!
            allow = Path(tmp) / "allow2.txt"
            allow.write_text("文件传输助手\n", encoding="utf-8")
            ldir = Path(tmp) / "locks"
            adir = Path(tmp) / "aud"

            class DevResolvingCaller:
                def list_devices_supported(self):
                    return True

                def __call__(self, tool: str, args: dict):
                    if tool == "list_devices":
                        return {"devices": [{"udid": "TEST-IOS-UDID-000000000001", "name": "Test iPhone"}]}
                    if tool == "list_elements":
                        return {"elements": [{"text": "文件传输助手", "frame": {"x": 120, "y": 54, "width": 120, "height": 20}}, {"text": "发送", "frame": {"x": 310, "y": 500, "width": 50, "height": 30}}]}
                    return {"ok": True}

            caller = DevResolvingCaller()
            tr1 = send_wechat_guarded(device="Test iPhone", target_chat="文件传输助手", message="a", call_tool=caller, allowlist_path=allow, audit_dir=adir, lock_dir=ldir)
            tr2 = send_wechat_guarded(device="TEST-IOS-UDID-000000000001", target_chat="文件传输助手", message="b", call_tool=caller, allowlist_path=allow, audit_dir=adir, lock_dir=ldir)
            self.assertNotEqual(tr1["audit_screenshot"], tr2["audit_screenshot"])
            self.assertEqual(len(list(ldir.glob(".poki-device-*.lock"))), 1)

            s3.close()
            s4.close()

    # --- Scheme A (CC Design): Async Voice Confirm, Queued Expiry, Poki 300s Orphan, Deadline, Fragment Silence & Filler Cleanup ---
    def test_scheme_a_async_voice_confirm_and_expiry_and_poki_deadline_and_fragments(self):
        # 1. Spoken filler cleanup & doubled prefix normalization
        self.assertEqual(
            parse_voice_command("跟跟文件助手说一声，测试封板了。"),
            {"intent": "compose_wechat", "target_spoken": "文件助手", "message": "测试封板了"},
        )
        self.assertEqual(
            parse_voice_command("跟文件助手说一声测试封板"),
            {"intent": "compose_wechat", "target_spoken": "文件助手", "message": "测试封板"},
        )
        self.assertEqual(
            parse_voice_command("跟文件助手说一下周见"),
            {"intent": "compose_wechat", "target_spoken": "文件助手", "message": "一下周见"},
        )
        self.assertEqual(parse_voice_command("给文件助手说一声")["intent"], "compose_incomplete")

        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            env = tmp_path / "env"
            env.write_text("", encoding="utf-8")
            store = HubStore(tmp_path / "hub.db")
            fc = FakeGlassesClient()

            # 2. <=2-char unrecognized fragment ('跟。') is silently ignored (NO reply, NO LLM call!)
            llm_called = 0
            fc.events.append({
                "sequence": 1, "source": "NATIVE", "text": "跟。",
                "identityBasis": "native_wake_self",
                "replyTarget": {"path": "/v1/assistant/native/reply", "wakeID": "w-frag"},
            })
            res_f = poll_once(
                store, fc, tmp_path / "out.jsonl", check_todos=False,
                intent_resolver=lambda t: (_ for _ in ()).throw(AssertionError("should not call LLM on 1-char fragment")),
                env_file=env,
            )
            self.assertEqual(res_f["voice_handled"][0]["intent"], "fragment_ignored")
            self.assertEqual(len(fc.replies), 0)
            self.assertEqual(llm_called, 0)

            # 3. Async Step-2 confirm: instant '收到' reply, non-blocking poll_once, duplicate '确认' says '正在后台发送中', executor sends strictly once!
            store.upsert_items([
                DecisionItem("async-1", "glasses_voice", "general", "wechat_reply", "文件传输助手", "测试异步", "异步封板", 1, "L2", "high")
            ])
            armed = store.transition_status(1, ("pending",), "awaiting_second_confirm", "glasses_voice", expected_revision=1, voice_binding_mode="self")
            self.assertIsNotNone(armed)

            enqueued: list[int] = []
            fc.events.append({
                "sequence": 2, "source": "NATIVE", "text": "确认。",
                "identityBasis": "native_wake_self",
                "replyTarget": {"path": "/v1/assistant/native/reply", "wakeID": "w-c1"},
            })
            r_ack = poll_once(
                store, fc, tmp_path / "out.jsonl", poki_device="DEV-1", check_todos=False,
                enqueue_execution=lambda jid: enqueued.append(jid),
                env_file=env,
            )
            self.assertEqual(len(enqueued), 1)
            self.assertEqual(r_ack["approved"][0]["dispatch"]["status"], "queued_async")
            self.assertIn("收到", fc.replies[-1][1])
            self.assertEqual(store.get_job(enqueued[0])["state"], "queued")

            # Duplicate '确认。' while job #1 is queued/in-flight -> friendly '正在后台发送中' reply, NO second job!
            fc.events.append({
                "sequence": 3, "source": "NATIVE", "text": "确认。",
                "identityBasis": "native_wake_self",
                "replyTarget": {"path": "/v1/assistant/native/reply", "wakeID": "w-c2"},
            })
            r_dup = poll_once(
                store, fc, tmp_path / "out.jsonl", poki_device="DEV-1", check_todos=False,
                enqueue_execution=lambda jid: enqueued.append(jid),
                env_file=env,
            )
            self.assertEqual(len(enqueued), 1)
            self.assertEqual(r_dup["voice_handled"][0]["status"], "already_in_progress")
            self.assertIn("正在后台发送中", fc.replies[-1][1])

            # Background executor runs the claimed job ONCE and pushes ONE unified notification!
            poki_runs = []
            ex_out = execute_queued_job(
                store, fc, fc, job_id=enqueued[0], poki_device="DEV-1",
                poki_sender=lambda **kw: poki_runs.append(kw) or {"sent": True, "audit_screenshot": "/tmp/a.png"},
                poki_caller_factory=lambda: None,
                env_file=env,
            )
            self.assertEqual(ex_out["status"], "executed")
            self.assertEqual(len(poki_runs), 1)
            self.assertIsNone(poki_runs[0]["glasses_client"])
            self.assertEqual(store.get_job(enqueued[0])["state"], "done")
            self.assertEqual(len(fc.notifs), 1)
            self.assertIn("微信已代发", fc.notifs[0][0])

            # 4. Expired queued job (>120s) MUST NOT execute and MUST notify failure!
            store.upsert_items([
                DecisionItem("exp-2", "glasses_voice", "general", "wechat_reply", "文件传输助手", "旧单", "过期不发", 1, "L2", "high")
            ])
            store.transition_status(2, ("pending",), "awaiting_second_confirm", "glasses_voice", expected_revision=1)
            _, _, exp_job = store.atomic_step2_approve_and_create_job(
                decision_id=2, expected_revision=1, channel="glasses_voice", executor="poki_wechat", initial_state="queued"
            )
            store.conn.execute("UPDATE jobs SET created_at = '2020-01-01T00:00:00' WHERE id = ?", (int(exp_job["id"]),))
            exp_called = []
            ex_exp = execute_queued_job(
                store, fc, fc, job_id=int(exp_job["id"]), poki_device="DEV-1",
                poki_sender=lambda **kw: exp_called.append(kw) or {"sent": True},
                poki_caller_factory=lambda: None,
                env_file=env,
            )
            self.assertEqual(ex_exp["status"], "expired")
            self.assertEqual(len(exp_called), 0)
            self.assertEqual(store.get_job(int(exp_job["id"]))["state"], "failed")
            self.assertIn("排队超时", fc.notifs[-1][1])

            # 5. Poki starting job at 120s is NOT orphaned (300s Poki threshold), while T3 at 120s IS orphaned & notifies!
            from datetime import datetime, timedelta
            two_min_ago = (datetime.now() - timedelta(seconds=120)).isoformat(timespec="seconds")
            store.upsert_items([
                DecisionItem("p-slow", "glasses_voice", "general", "wechat_reply", "文件传输助手", "慢单", "hi", 1, "L2", "high"),
                DecisionItem("t-dead", "glasses_voice", "alpha-api", "t3_task", "T3", "死单", "查状态", 1, "L2", "low"),
            ])
            j_ps, _ = store.create_job_if_absent(idempotency_key="p-slow:3", decision_id=3, decision_revision=1, executor="poki_wechat")
            j_td, _ = store.create_job_if_absent(idempotency_key="t-dead:4", decision_id=4, decision_revision=1, executor="t3_code")
            store.conn.execute("UPDATE jobs SET created_at = ?, updated_at = ? WHERE id IN (?, ?)", (two_min_ago, two_min_ago, int(j_ps["id"]), int(j_td["id"])))
            rec = reconcile_jobs(store, fc, openrayneo_client=None, starting_timeout_s=90.0, env_file=env)
            self.assertEqual(store.get_job(int(j_ps["id"]))["state"], "starting")
            self.assertEqual(store.get_job(int(j_td["id"]))["state"], "outcome_unknown")
            self.assertTrue(any(c["decision_id"] == 4 for c in rec["callbacks_sent"]))
            self.assertTrue(any("不要重复发" in b for _, b in fc.notifs))

            # 6. Poki total_deadline_s aborts safely BEFORE tapping send!
            allow = tmp_path / "allow_dl.txt"
            allow.write_text("文件传输助手\n", encoding="utf-8")
            sent_taps = []

            def slow_caller(tool: str, args: dict):
                if tool == "type_text":
                    time.sleep(0.08)
                    return {"ok": True}
                if tool == "tap":
                    sent_taps.append(args)
                if tool == "list_elements":
                    return {"elements": [{"text": "文件传输助手", "frame": {"x": 120, "y": 54, "width": 120, "height": 20}}, {"text": "发送", "frame": {"x": 310, "y": 500, "width": 50, "height": 30}}]}
                return {"ok": True}

            from poki_wechat_sender import GuardrailAbort
            with self.assertRaises(GuardrailAbort) as ctx_dl:
                send_wechat_guarded(
                    device="DEV-DL", target_chat="文件传输助手", message="hi",
                    call_tool=slow_caller, allowlist_path=allow, audit_dir=tmp_path / "aud_dl", lock_dir=tmp_path / "lk_dl",
                    total_deadline_s=0.05,
                )
            self.assertIn("total_deadline_s", str(ctx_dl.exception))
            self.assertEqual(sent_taps, [])
            store.close()

    def test_openai_chat_completions_gateway_for_lovely_rayneo_io(self) -> None:
        """Verify /v1/chat/completions supports LovelyRayNeoio SSE + JSON, Ping, WeChat compose -> async confirm, and chat passthrough."""
        import threading
        import urllib.error
        import urllib.request
        from hub_server import create_hub_server

        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            db = tmp / "hub.db"
            outbox = tmp / "outbox.jsonl"
            env = tmp / "env"
            env.write_text("HUB_API_TOKEN=test-gw-token\nPOKI_DEVICE_ID=DEV-GW\n", encoding="utf-8")

            enqueued_jids: list[int] = []
            proxy_calls: list[dict] = []
            srv = create_hub_server(
                host="127.0.0.1",
                port=0,
                db_path=db,
                outbox_path=outbox,
                env_file=env,
                api_token="test-gw-token",
                enable_t3=True,
                poki_device="DEV-GW",
                enqueue_execution=lambda jid: enqueued_jids.append(jid),
                target_resolver=lambda spoken: {"matched": "文件传输助手"} if "传输助手" in spoken else {"matched": None},
                upstream_chat_proxy=lambda req: proxy_calls.append(req) or "通用回复：量子纠缠是一种量子关联。",
            )
            port = srv.server_address[1]
            t = threading.Thread(target=srv.serve_forever, daemon=True)
            t.start()
            try:
                base = f"http://127.0.0.1:{port}"

                def post_chat(messages: list[dict], *, stream: bool = False, token: str = "test-gw-token") -> tuple[int, str, str]:
                    req = urllib.request.Request(
                        f"{base}/v1/chat/completions",
                        data=json.dumps({"model": "rayneo-hub", "stream": stream, "messages": messages}, ensure_ascii=False).encode("utf-8"),
                        headers={"Content-Type": "application/json", "Authorization": f"Bearer {token}"},
                        method="POST",
                    )
                    try:
                        with urllib.request.urlopen(req, timeout=5.0) as r:
                            return r.status, str(r.headers.get("Content-Type") or ""), r.read().decode("utf-8")
                    except urllib.error.HTTPError as e:
                        body = e.read().decode("utf-8")
                        e.close()
                        return e.code, "", body

                # 1. Unauthorized must fail with 401
                code, _, _ = post_chat([{"role": "user", "content": "Ping"}], token="wrong")
                self.assertEqual(code, 401)

                # 2. LovelyRayNeoio testConnection() Ping probe -> OK
                code, _, raw = post_chat([{"role": "user", "content": "Ping"}], stream=False)
                self.assertEqual(code, 200)
                self.assertEqual(json.loads(raw)["choices"][0]["message"]["content"], "OK")

                # 3. Compose WeChat via SSE -> Step-1 awaiting_second_confirm + voice_preview_binding
                code, ctype, raw = post_chat([{"role": "user", "content": "给文件传输助手发消息说晚点到"}], stream=True)
                self.assertEqual(code, 200)
                self.assertIn("text/event-stream", ctype)
                self.assertIn("文件传输助手", raw)
                self.assertIn("data: [DONE]", raw)
                self.assertEqual(enqueued_jids, [])

                # 4. Next turn "确认。" via SSE -> Scheme-A instant async ack + queued job in DB
                code, ctype, raw = post_chat([{"role": "user", "content": "确认。"}], stream=True)
                self.assertEqual(code, 200)
                self.assertIn("text/event-stream", ctype)
                self.assertIn("收到", raw)
                self.assertIn("后台发送中", raw)
                self.assertEqual(len(enqueued_jids), 1)
                store = HubStore(db)
                try:
                    j = store.get_job(enqueued_jids[0])
                    self.assertIsNotNone(j)
                    self.assertEqual(j["state"], "queued")
                finally:
                    store.close()

                # 5. Open-domain general Q&A -> transparently proxied without mutating hub.db
                code, ctype, raw = post_chat([{"role": "user", "content": "什么是量子纠缠？"}], stream=True)
                self.assertEqual(code, 200)
                self.assertIn("text/event-stream", ctype)
                self.assertIn("量子纠缠", raw)
                self.assertEqual(len(proxy_calls), 1)
            finally:
                srv.shutdown()
                srv.server_close()


if __name__ == "__main__":
    unittest.main()
