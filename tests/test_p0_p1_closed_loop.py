"""Adversarial-review closure tests covering ALL Round-1 (11) & Round-2 (8) GPT blockers + P2."""
from __future__ import annotations

import http.server
import json
import os
import stat
import sys
import tempfile
import threading
import unittest
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from approval_hub import (
    HubStore,
    action_confirm,
    action_update_draft,
    action_update_project,
    poll_once,
    reconcile_jobs,
    sync_openrayneo_records,
    sync_to_glasses,
)
from hub_server import create_hub_server, ensure_hub_api_token, sign_action_token, sign_batch_token
from notifier import HubNotifier
from openrayneo_client import OpenRayneoClient
from tests.test_hub import FakeBridgeState, start_fake_servers
from tests.test_t3_and_antifatigue import FakeGlassesClient
from triage_engine import DecisionItem


class TestP0P1ClosedLoop(unittest.TestCase):
    def test_blocker1_and_2_mobile_step1_replay_and_stale_view_and_stale_batch(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            db_path = tmp_path / "hub.db"
            outbox = tmp_path / "outbox.jsonl"
            env_file = tmp_path / "env"
            secret = "test-hub-secret-b12"
            env_file.write_text(f"HUB_API_TOKEN={secret}\n", encoding="utf-8")

            store = HubStore(db_path)
            store.upsert_items([
                DecisionItem("b1-wc", "swato_client", "alpha-api", "wechat_reply", "文件传输助手", "测试微信", "你好测试", 1, "L2", "low"),
                DecisionItem("b1-t3", "swato_supplier", "alpha-api", "t3_task", "S供-上游", "核查倍率", "排查上游倍率", 1, "L2", "low"),
            ])
            store.close()

            poki_calls: list[dict] = []
            t3_calls: list[dict] = []
            srv = create_hub_server(
                host="127.0.0.1",
                port=0,
                db_path=db_path,
                outbox_path=outbox,
                env_file=env_file,
                api_token=secret,
                enable_t3=True,
                poki_device="TEST-UDID",
                notifier_factory=lambda: FakeGlassesClient(),
                poki_sender=lambda **kw: poki_calls.append(kw) or {"sent": True, "audit_screenshot": "/tmp/a.png"},
                poki_caller_factory=lambda: None,
                t3_dispatcher=lambda **kw: t3_calls.append(kw) or {"status": "dispatched", "project": kw["project"], "thread_id": "t-b1"},
            )
            threading.Thread(target=srv.serve_forever, daemon=True).start()
            base = f"http://127.0.0.1:{srv.server_port}"
            try:
                # 1. Blocker #1: Replay exact same Step-1 confirm token TWICE for WeChat AND T3 -> external calls MUST stay 0!
                tok_wc_1 = sign_action_token(secret, decision_id=1, revision=1, action="confirm", expected_status="pending")
                with urllib.request.urlopen(urllib.request.Request(f"{base}/v1/action/confirm?token={tok_wc_1}", method="POST")) as r:
                    self.assertEqual(r.status, 200)
                with self.assertRaises(urllib.error.HTTPError) as ctx1:
                    urllib.request.urlopen(urllib.request.Request(f"{base}/v1/action/confirm?token={tok_wc_1}", method="POST"))
                self.assertEqual(ctx1.exception.code, 409)
                ctx1.exception.close()
                self.assertEqual(len(poki_calls), 0)

                tok_t3_1 = sign_action_token(secret, decision_id=2, revision=1, action="confirm", expected_status="pending")
                with urllib.request.urlopen(urllib.request.Request(f"{base}/v1/action/confirm?token={tok_t3_1}", method="POST")) as r:
                    self.assertEqual(r.status, 200)
                with self.assertRaises(urllib.error.HTTPError) as ctx2:
                    urllib.request.urlopen(urllib.request.Request(f"{base}/v1/action/confirm?token={tok_t3_1}", method="POST"))
                self.assertEqual(ctx2.exception.code, 409)
                ctx2.exception.close()
                self.assertEqual(len(t3_calls), 0)

                # Stale Step-1 view URL after #1 moved to awaiting_second_confirm MUST return 409 (no Step-2 buttons minted!)
                view_step1_stale = sign_action_token(secret, decision_id=1, revision=1, action="view", expected_status="pending")
                with self.assertRaises(urllib.error.HTTPError) as ctx_sv:
                    urllib.request.urlopen(f"{base}/v1/action/view?token={view_step1_stale}")
                self.assertEqual(ctx_sv.exception.code, 409)
                ctx_sv.exception.close()

                # 2. Blocker #2 & #10: Edit #2 draft -> old view/set-project/confirm HTML return 409; stale batch hides new summary!
                view_old = sign_action_token(secret, decision_id=2, revision=1, action="view", expected_status="pending")
                proj_old = sign_action_token(secret, decision_id=2, revision=1, action="set_project", expected_status="pending")
                batch_old = sign_batch_token(secret, [(1, 1), (2, 1)])
                s = HubStore(db_path)
                action_update_draft(s, 2, "机密新版摘要内容XYZ", expected_revision=1)
                s.conn.execute("UPDATE decisions SET summary = '机密新版标题XYZ' WHERE id = 2")
                s.close()

                with self.assertRaises(urllib.error.HTTPError) as ctx_v:
                    urllib.request.urlopen(f"{base}/v1/action/view?token={view_old}")
                self.assertEqual(ctx_v.exception.code, 409)
                body_v = ctx_v.exception.read().decode("utf-8")
                ctx_v.exception.close()
                self.assertNotIn("/v1/action/confirm", body_v)

                with self.assertRaises(urllib.error.HTTPError) as ctx_p:
                    urllib.request.urlopen(urllib.request.Request(
                        f"{base}/v1/action/set-project?token={proj_old}",
                        data=urllib.parse.urlencode({"project": "gamma-web"}).encode("utf-8"),
                        method="POST",
                    ))
                self.assertEqual(ctx_p.exception.code, 409)
                ctx_p.exception.close()

                with urllib.request.urlopen(f"{base}/v1/action/batch?token={batch_old}") as br:
                    bhtml = br.read().decode("utf-8")
                self.assertIn("旧批次条目已失效", bhtml)
                self.assertNotIn("机密新版标题XYZ", bhtml)
            finally:
                srv.shutdown()
                srv.server_close()

    def test_round2_blocker4_missing_identity_rejected_and_voice_preview_isolated_from_mobile(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = HubStore(Path(tmp) / "hub.db")
            outbox = Path(tmp) / "outbox.jsonl"
            fc = FakeGlassesClient()
            store.upsert_items([
                DecisionItem("va", "swato_client", "alpha-api", "wechat_reply", "文件传输助手", "任务A", "正文A", 1, "L2", "low"),
                DecisionItem("vb", "swato_client", "alpha-api", "wechat_reply", "文件传输助手", "任务B", "正文B", 1, "L2", "low"),
            ])
            poki_calls: list[dict] = []
            fake_poki = lambda **kw: poki_calls.append(kw) or {"sent": True}

            # 1. Arm #1 to awaiting_second_confirm, then send event WITH valid replyTarget BUT MISSING identityBasis -> MUST NOT execute!
            action_confirm(store, fc, outbox, decision_id=1, poki_device="DEV", poki_sender=fake_poki, poki_caller_factory=lambda: None)
            self.assertEqual(store.get_decision(1)["status"], "awaiting_second_confirm")
            fc.events = [
                {"sequence": 1, "text": "确认发送 1", "replyTarget": {"path": "/v1/assistant/native/reply", "wakeID": "w-noid"}},
            ]
            r_noid = poll_once(store, fc, outbox, poki_device="DEV", poki_sender=fake_poki, poki_caller_factory=lambda: None)
            self.assertEqual(r_noid["voice_handled"][0]["intent"], "ignored_non_interactive")
            self.assertEqual(len(poki_calls), 0)

            # 2. Bare voice "确认" WITHOUT prior voice preview -> MUST NOT execute anything!
            fc.events.append({
                "sequence": 2,
                "text": "确认",
                "identityBasis": "native_wake_self",
                "replyTarget": {"path": "/v1/assistant/native/reply", "wakeID": "w-nobind"},
            })
            r_nb = poll_once(store, fc, outbox, poki_device="DEV", poki_sender=fake_poki, poki_caller_factory=lambda: None)
            self.assertEqual(len(poki_calls), 0)
            self.assertEqual(r_nb["voice_handled"][0]["status"], "no_voice_preview")

            # 3. Voice previews A (#1 via next_item), THEN mobile confirms B (#2 Step 1) -> bare voice "确认" MUST execute ONLY A (never B)!
            store.set_kv("focused_decision_id", "")
            fc.events.append({
                "sequence": 3,
                "text": "下一条",
                "identityBasis": "native_wake_self",
                "replyTarget": {"path": "/v1/assistant/native/reply", "wakeID": "w-next"},
            })
            poll_once(store, fc, outbox, poki_device="DEV", poki_sender=fake_poki, poki_caller_factory=lambda: None)
            self.assertEqual(store.get_voice_preview_binding()["decision_id"], 1)

            # Mobile confirms #2 Step 1 -> enters awaiting_second_confirm, MUST NOT hijack voice preview binding!
            action_confirm(store, fc, outbox, decision_id=2, poki_device="DEV", channel="mobile_http", poki_sender=fake_poki, poki_caller_factory=lambda: None)
            self.assertEqual(store.get_decision(2)["status"], "awaiting_second_confirm")
            self.assertEqual(store.get_voice_preview_binding()["decision_id"], 1)

            # Now bare voice "确认" -> executes ONLY A (#1)!
            fc.events.append({
                "sequence": 4,
                "text": "确认",
                "identityBasis": "native_wake_self",
                "replyTarget": {"path": "/v1/assistant/native/reply", "wakeID": "w-conf"},
            })
            poll_once(store, fc, outbox, poki_device="DEV", poki_sender=fake_poki, poki_caller_factory=lambda: None)
            self.assertEqual(len(poki_calls), 1)
            self.assertEqual(poki_calls[0]["message"], "正文A")
            self.assertEqual(store.get_decision(2)["status"], "awaiting_second_confirm")
            store.close()

    def test_round2_blocker5_stale_confirm_todo_rejected_and_orphan_recovery_preserves_done(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = HubStore(Path(tmp) / "hub.db")
            store.upsert_items([
                DecisionItem("s1", "swato_client", "alpha-api", "wechat_reply", "文件传输助手", "测试", "草稿v1", 1, "L2", "low"),
            ])
            # Arm rev 1, edit to rev 2, arm rev 2 with todo c2
            store.transition_status(1, ("pending",), "awaiting_second_confirm", "mac_hud", expected_revision=1)
            action_update_draft(store, 1, "草稿v2", expected_revision=1)
            store.transition_status(1, ("pending",), "awaiting_second_confirm", "mac_hud", expected_revision=2)
            self.assertTrue(store.attach_confirm_todo(1, "todo-v2", expected_revision=2))
            # Late device callback for rev 1 MUST be rejected and MUST NOT overwrite todo-v2!
            self.assertFalse(store.attach_confirm_todo(1, "todo-v1-stale", expected_revision=1))
            self.assertEqual(store.get_decision(1)["glasses_confirm_todo_id"], "todo-v2")

            # Conditional orphan recovery MUST NOT overwrite a job that already finished!
            job, _ = store.create_job_if_absent(idempotency_key="t3_code:d1:r2", decision_id=1, decision_revision=2, executor="t3_code")
            store.update_job(int(job["id"]), state="done", external_ref="thr-ok", result_summary="已完成")
            self.assertIsNone(store.recover_orphaned_starting_job(int(job["id"])))
            self.assertEqual(store.get_job(int(job["id"]))["state"], "done")
            store.close()

    def test_round2_blocker6_zero_t3_cap_concurrent_slot_and_midnight_push_refund_and_stranded_claim(self):
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "hub.db"
            outbox = Path(tmp) / "outbox.jsonl"
            env_zero = Path(tmp) / "env_zero"
            env_zero.write_text("DAILY_T3_CAP=0\n", encoding="utf-8")

            s0 = HubStore(db_path)
            s0.upsert_items([
                DecisionItem("z1", "swato_supplier", "alpha-api", "t3_task", "S供1", "任务1", "核查1", 1, "L2", "low"),
                DecisionItem("z2", "swato_supplier", "alpha-api", "t3_task", "S供2", "任务2", "核查2", 1, "L2", "low"),
            ])
            fc = FakeGlassesClient()
            action_confirm(s0, fc, outbox, decision_id=1, enable_t3=True, env_file=env_zero)
            # DAILY_T3_CAP=0 MUST strictly block dispatch (never unlimited!)
            t3_calls = []
            z_res = action_confirm(
                s0, fc, outbox, decision_id=1, expected_revision=1, expected_status="awaiting_second_confirm",
                enable_t3=True, t3_dispatcher=lambda **kw: t3_calls.append(kw) or {"status": "dispatched", "thread_id": "t0"},
                env_file=env_zero,
            )
            self.assertEqual(z_res["record"]["dispatch"]["status"], "t3_daily_capped")
            self.assertEqual(len(t3_calls), 0)

            # Original-date push refund (across midnight!) & stranded claim recovery
            tok, batch, _ = s0.atomic_claim_remote_push_batch(tiers=("L2",), max_items=2, daily_cap=8, claim_date="2026-11-25")
            self.assertEqual(len(batch), 1)  # #2 is still pending
            self.assertEqual(s0.daily_push_count("2026-11-25"), 1)
            # Release refunds 2026-11-25 (NOT today!), and second release is idempotent no-op!
            self.assertTrue(s0.release_remote_push_claim(tok))
            self.assertFalse(s0.release_remote_push_claim(tok))
            self.assertEqual(s0.daily_push_count("2026-11-25"), 0)

            # Stranded claim recovers to outcome_unknown
            tok2, batch2, _ = s0.atomic_claim_remote_push_batch(tiers=("L2",), max_items=2, daily_cap=8, claim_date="2026-11-25")
            self.assertEqual(len(batch2), 1)
            rec_claims = s0.recover_stranded_push_claims(older_than_s=0.0)
            self.assertEqual(rec_claims, [tok2])
            self.assertTrue(str(s0.get_decision(2)["glasses_todo_id"]).startswith("push-unknown-"))
            s0.close()

    def test_round2_blocker7_reorder_insert_delete_candidates_without_requeuing_approved(self):
        state = FakeBridgeState()
        b_srv, l_srv = start_fake_servers(state)
        try:
            with tempfile.TemporaryDirectory() as tmp:
                env_file = Path(tmp) / "env"
                env_file.write_text("", encoding="utf-8")
                store = HubStore(Path(tmp) / "hub.db")
                or_client = OpenRayneoClient(base_url=f"http://127.0.0.1:{b_srv.server_port}", token=state.token)

                # r1 has [A, B]
                state.records = [{
                    "id": "rec-multi",
                    "revision": 1,
                    "title": "客户电话",
                    "summary": "1. 排查 alpha 网关 500 报错\n2. 核查 alpha 上游倍率变动",
                    "createdAt": 1000,
                    "endedAt": 2000,
                }]
                sync_openrayneo_records(store, or_client, env_file=env_file)
                self.assertEqual(len(store.list_pending(limit=10)), 2)
                # Approve A (#1), arm B (#2) to awaiting_second_confirm
                store.transition_status(1, ("pending",), "approved", "mac_hud", expected_revision=1)
                store.transition_status(2, ("pending",), "awaiting_second_confirm", "mac_hud", expected_revision=1)

                # r2 REORDERS to [B, C, A] (inserting C, swapping A and B!)
                state.records = [{
                    "id": "rec-multi",
                    "revision": 2,
                    "title": "客户电话",
                    "summary": "1. 核查 alpha 上游倍率变动\n2. 优化 gamma-web 渲染性能\n3. 排查 alpha 网关 500 报错",
                    "createdAt": 1000,
                    "endedAt": 3000,
                }]
                sync_openrayneo_records(store, or_client, env_file=env_file)
                # A (#1) MUST remain approved (NOT re-queued as duplicate!)
                self.assertEqual(store.get_decision(1)["status"], "approved")
                # B (#2) refreshed in-place (rev 2, status reset to pending)
                self.assertEqual(store.get_decision(2)["revision"], 2)
                self.assertEqual(store.get_decision(2)["status"], "pending")
                # C (#3) inserted cleanly as new pending item; NO 4th duplicate item for A!
                self.assertIsNotNone(store.get_decision(3))
                self.assertIn("gamma-web", store.get_decision(3)["summary"])
                self.assertIsNone(store.get_decision(4))

                # r3 DELETES B & rewords approved A -> B becomes non-actionable superseded_source (cannot execute!),
                # approved A preserved, ambiguous reworded candidate flagged high-risk verify!
                store.transition_status(2, ("pending",), "awaiting_second_confirm", "mac_hud", expected_revision=2)
                state.records = [{
                    "id": "rec-multi",
                    "revision": 3,
                    "title": "客户电话",
                    "summary": "1. 优化 gamma-web 渲染性能\n2. 紧急排查 alpha 网关 500 报错并回滚",
                    "createdAt": 1000,
                    "endedAt": 4000,
                }]
                sync_openrayneo_records(store, or_client, env_file=env_file)
                self.assertEqual(store.get_decision(1)["status"], "approved")
                self.assertEqual(store.get_decision(2)["status"], "superseded_source")
                self.assertEqual(store.get_decision(2)["execution_note"], "deleted_from_source_record")
                # Deleted B MUST NOT be executable!
                t3_calls: list[dict] = []
                del_res = action_confirm(
                    store, FakeGlassesClient(), Path(tmp) / "outbox.jsonl",
                    decision_id=2, enable_t3=True,
                    t3_dispatcher=lambda **kw: t3_calls.append(kw) or {"status": "dispatched", "thread_id": "t-bad"},
                )
                self.assertEqual(del_res["status"], "not_actionable")
                self.assertEqual(len(t3_calls), 0)
                reworded = store.get_decision(4)
                self.assertIsNotNone(reworded)
                self.assertEqual(reworded["risk"], "high")
                self.assertEqual(reworded["execution_note"], "record_revised_after_approval_verify")
                # Late older revision r2 arriving AFTER r3 MUST be rejected atomically and CANNOT resurrect deleted B!
                state.records = [{
                    "id": "rec-multi",
                    "revision": 2,
                    "title": "客户电话",
                    "summary": "1. 核查 alpha 上游倍率变动\n2. 优化 gamma-web 渲染性能",
                    "createdAt": 1000,
                    "endedAt": 3000,
                }]
                sync_openrayneo_records(store, or_client, env_file=env_file)
                self.assertEqual(store.get_decision(2)["status"], "superseded_source")
                store.close()
        finally:
            b_srv.shutdown()
            b_srv.server_close()
            l_srv.shutdown()
            l_srv.server_close()

    def test_round2_blocker1_mobile_step2_push_when_bridge_online_and_blocker9_concurrent_callback_and_p2(self):
        state = FakeBridgeState()
        b_srv, l_srv = start_fake_servers(state)
        ntfy_msgs: list[dict] = []

        class FakeNtfy(http.server.BaseHTTPRequestHandler):
            def log_message(self, *a): pass
            def do_POST(self):
                n = int(self.headers.get("Content-Length") or "0")
                ntfy_msgs.append(json.loads(self.rfile.read(n).decode("utf-8")))
                self.send_response(200)
                self.end_headers()
                self.wfile.write(b'{"id":"ok"}')

        nsrv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), FakeNtfy)
        threading.Thread(target=nsrv.serve_forever, daemon=True).start()
        try:
            with tempfile.TemporaryDirectory() as tmp:
                tmp_path = Path(tmp)
                env_file = tmp_path / "env"
                tok = ensure_hub_api_token(env_file)
                self.assertEqual(stat.S_IMODE(os.stat(env_file).st_mode), 0o600)
                with env_file.open("a", encoding="utf-8") as fh:
                    fh.write("HUB_PUBLIC_BASE_URL=http://100.64.0.1:8778\n")

                store = HubStore(tmp_path / "hub.db")
                outbox = tmp_path / "outbox.jsonl"
                or_client = OpenRayneoClient(base_url=f"http://127.0.0.1:{b_srv.server_port}", token=state.token)
                notifier = HubNotifier(
                    env_file=env_file,
                    ntfy_url=f"http://127.0.0.1:{nsrv.server_port}/demo-topic",
                    openrayneo=or_client,
                )
                self.assertTrue(notifier.openrayneo_online())

                # Blocker #1: mobile Step-1 confirm while Bridge IS ONLINE MUST STILL send Step-2 ntfy push to phone!
                store.upsert_items([
                    DecisionItem("m-on", "swato_supplier", "alpha-api", "t3_task", "S供", "核查500", "排查日志", 1, "L2", "low", source_ref={"record_id": "rec-9", "source_revision": 2}),
                ])
                action_confirm(store, notifier, outbox, decision_id=1, enable_t3=True, channel="mobile_http", env_file=env_file)
                self.assertEqual(len(ntfy_msgs), 1)
                self.assertIn("请二次确认派T3", ntfy_msgs[-1]["title"])
                self.assertEqual(len(ntfy_msgs[-1]["actions"]), 3)

                # Blocker #9: concurrent reconcile_jobs on two connections sends callback strictly ONCE + independent derived retry!
                action_confirm(
                    store, notifier, outbox, decision_id=1, expected_revision=1, expected_status="awaiting_second_confirm",
                    enable_t3=True, channel="mobile_http",
                    t3_dispatcher=lambda **kw: {"status": "dispatched", "project": "alpha-api", "thread_id": "thr-9", "link": "https://app.t3.codes/9"},
                    env_file=env_file,
                )
                before_done = len(ntfy_msgs)
                barrier = threading.Barrier(2)

                def run_rec():
                    st = HubStore(tmp_path / "hub.db")
                    try:
                        n2 = HubNotifier(env_file=env_file, ntfy_url=f"http://127.0.0.1:{nsrv.server_port}/demo-topic", probe_openrayneo=False)
                        barrier.wait(timeout=5)
                        reconcile_jobs(st, n2, status_fetcher=lambda tid: {"ok": True, "state": "done", "summary": "全部修复"})
                    finally:
                        st.close()

                t1 = threading.Thread(target=run_rec)
                t2 = threading.Thread(target=run_rec)
                t1.start(); t2.start(); t1.join(timeout=10); t2.join(timeout=10)
                # Strictly ONE completion push across 2 concurrent reconcilers!
                self.assertEqual(len(ntfy_msgs) - before_done, 1)
                # Derived still pending -> Bridge back online writes derived WITHOUT duplicating push!
                self.assertEqual(store.get_job(1)["derived_state"], "pending")
                r_wb = reconcile_jobs(store, notifier, status_fetcher=lambda tid: {"ok": True, "state": "done", "summary": "全部修复"}, openrayneo_client=or_client)
                self.assertEqual(len(r_wb["derived_written"]), 1)
                self.assertEqual(len(ntfy_msgs) - before_done, 1)
                store.close()
        finally:
            nsrv.shutdown()
            nsrv.server_close()
            b_srv.shutdown()
            b_srv.server_close()
            l_srv.shutdown()
            l_srv.server_close()

    def test_p1_openrayneo_captions_hud_and_non_disruptive_409_fallback(self):
        state = FakeBridgeState()
        b_srv, l_srv = start_fake_servers(state)
        try:
            client = OpenRayneoClient(base_url=f"http://127.0.0.1:{b_srv.server_port}", token=state.token)
            r1 = client.show_hud_overlay("标题1", "正文1", duration_s=12.0)
            self.assertTrue(r1["sent"])
            self.assertEqual(r1["channel"], "captions")
            self.assertEqual(state.prompts_called, 0)
            self.assertEqual(state.captions_started, 1)

            r2 = client.show_hud_overlay("标题2", "正文2", duration_s=0.15)
            self.assertTrue(r2["reused"])
            self.assertEqual(state.captions_started, 1)
            # Auto-stop timer MUST call /v1/captions/stop so glasses exit '实时字幕' and unblock native wake!
            import time as _time
            _time.sleep(0.35)
            self.assertGreaterEqual(state.captions_stopped, 1)
            self.assertIsNone(client._active_caption_sid)

            client._active_caption_sid = None
            state.captions_409 = True
            r3 = client.show_hud_overlay("标题3", "正文3")
            self.assertTrue(r3["sent"])
            self.assertEqual(r3["channel"], "notification")
            self.assertEqual(state.prompts_called, 0)

            # Verify reconcile_jobs pops compact font_size=1 /v1/captions/* HUD AND voice "看全文" opens manual-scroll teleprompter (scroll=3)!
            state.captions_409 = False
            before_caps = state.captions_started
            long_full = "贝塔项目检查完毕。\n" + ("详细提交记录与测试结果说明。" * 15)
            with tempfile.TemporaryDirectory() as tmp:
                store = HubStore(Path(tmp) / "hub.db")
                store.upsert_items([
                    DecisionItem("hud-cb", "glasses_voice", "beta-client", "t3_task", "T3-Code", "检查进度", "查进度", 1, "L2", "low"),
                ])
                job, _ = store.create_job_if_absent(idempotency_key="t3_code:d1:r1", decision_id=1, decision_revision=1, executor="t3_code")
                store.update_job(int(job["id"]), state="running", external_ref="thr-hud")
                rec = reconcile_jobs(
                    store,
                    client,
                    status_fetcher=lambda tid: {"ok": True, "state": "done", "summary": "贝塔项目检查完毕，工作区干净", "full_text": long_full},
                    openrayneo_client=client,
                )
                self.assertEqual(len(rec["callbacks_sent"]), 1)
                self.assertEqual(rec["callbacks_sent"][0]["hud_channel"], "captions")
                self.assertGreater(state.captions_started, before_caps)
                self.assertEqual(state.captions_start_configs[-1]["font_size"], 1)
                self.assertIn("看全文", state.captions_texts[-1]["text"])

                # Voice "看全文" stops native capture first & launches manual-scroll teleprompter (scroll=3, countdown=0)
                state.agent_events.append({
                    "sequence": 1,
                    "text": "看全文。",
                    "identityBasis": "native_wake_self",
                    "replyTarget": {"path": "/v1/assistant/native/reply", "wakeID": "w-read"},
                })
                r_read = poll_once(store, client, Path(tmp) / "outbox.jsonl", check_todos=False)
                self.assertEqual(r_read["voice_handled"][0]["intent"], "read_full")
                self.assertTrue(r_read["voice_handled"][0]["ok"])
                self.assertEqual(len(state.native_stops), 1)
                self.assertEqual(state.native_stops[0]["wakeID"], "w-read")
                self.assertEqual(len(state.teleprompters), 1)
                self.assertEqual(state.teleprompters[0]["settings"]["scroll"], 3)
                self.assertEqual(state.teleprompters[0]["settings"]["countdown"], 0)
                self.assertIn("详细提交记录与测试结果说明", state.teleprompters[0]["text"])
                store.close()
        finally:
            b_srv.shutdown()
            b_srv.server_close()
            l_srv.shutdown()
            l_srv.server_close()

    def test_round3_numbered_voice_confirm_rev_guard_and_bridge_epoch_reset(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = HubStore(Path(tmp) / "hub.db")
            outbox = Path(tmp) / "outbox.jsonl"
            fc = FakeGlassesClient()
            store.upsert_items([
                DecisionItem("r3v1", "swato_client", "alpha-api", "wechat_reply", "文件传输助手", "测试草稿", "旧草稿v1", 1, "L2", "low"),
            ])
            poki_calls: list[dict] = []
            fake_poki = lambda **kw: poki_calls.append(kw) or {"sent": True}

            # 1. User previews #1/r1 by voice ("同意 1") -> voice_preview_binding = (#1, r1, awaiting_second_confirm)
            fc.epoch = "ep-old"
            fc.events = [{
                "sequence": 100,
                "text": "同意 1",
                "identityBasis": "native_wake_self",
                "replyTarget": {"path": "/v1/assistant/native/reply", "wakeID": "w-100"},
            }]
            poll_once(store, fc, outbox, poki_device="DEV", poki_sender=fake_poki, poki_caller_factory=lambda: None)
            self.assertEqual(store.get_voice_preview_binding()["revision"], 1)
            self.assertEqual(int(store.get_kv("agent_cursor", "0")), 100)

            # 2. Mac edits #1 to r2 and re-previews #1/r2 to awaiting_second_confirm!
            action_update_draft(store, 1, "新版草稿v2-未听过", expected_revision=1)
            action_confirm(store, fc, outbox, decision_id=1, expected_revision=2, poki_device="DEV", channel="mac_hud", poki_sender=fake_poki, poki_caller_factory=lambda: None)
            self.assertEqual(store.get_decision(1)["status"], "awaiting_second_confirm")
            self.assertEqual(store.get_decision(1)["revision"], 2)

            # 3. User says numbered "确认发送 1" -> MUST NOT send r2! Must re-broadcast r2 and bind r2!
            fc.events.append({
                "sequence": 101,
                "text": "确认发送 1",
                "identityBasis": "native_wake_self",
                "replyTarget": {"path": "/v1/assistant/native/reply", "wakeID": "w-101"},
            })
            r_guard = poll_once(store, fc, outbox, poki_device="DEV", poki_sender=fake_poki, poki_caller_factory=lambda: None)
            self.assertEqual(len(poki_calls), 0)
            self.assertEqual(r_guard["voice_handled"][0]["status"], "repreview_required")
            self.assertEqual(store.get_voice_preview_binding()["revision"], 2)

            # 4. Now Bridge restarts with new epoch "ep-new" starting at sequence 1 -> MUST reset cursor to 0 and NOT skip seq 1 or seq 2!
            fc.epoch = "ep-new"
            fc.events = [{
                "sequence": 1,
                "text": "确认发送 1",
                "identityBasis": "native_wake_self",
                "replyTarget": {"path": "/v1/assistant/native/reply", "wakeID": "w-new-1"},
            }]
            r_ep1 = poll_once(store, fc, outbox, poki_device="DEV", poki_sender=fake_poki, poki_caller_factory=lambda: None)
            # Because epoch switch cleared old preview, seq 1 triggers repreview (not skipped!) and cursor becomes 1 (NOT 101!)
            self.assertEqual(r_ep1["voice_handled"][0]["sequence"], 1)
            self.assertEqual(r_ep1["voice_handled"][0]["status"], "repreview_required")
            self.assertEqual(int(store.get_kv("agent_cursor", "0")), 1)
            self.assertEqual(len(poki_calls), 0)

            # Second poll in new epoch receives seq 2 ("确认发送 1") -> NOT skipped, now executes r2!
            fc.events.append({
                "sequence": 2,
                "text": "确认发送 1",
                "identityBasis": "native_wake_self",
                "replyTarget": {"path": "/v1/assistant/native/reply", "wakeID": "w-new-2"},
            })
            r_ep2 = poll_once(store, fc, outbox, poki_device="DEV", poki_sender=fake_poki, poki_caller_factory=lambda: None)
            self.assertEqual(r_ep2["voice_handled"][0]["sequence"], 2)
            self.assertEqual(int(store.get_kv("agent_cursor", "0")), 2)
            self.assertEqual(len(poki_calls), 1)
            self.assertEqual(poki_calls[0]["message"], "新版草稿v2-未听过")
            store.close()

    def test_round3_same_summary_distinct_projects_and_interleaved_done_vs_waiting_and_step2_push_retry(self):
        from triage_engine import ingest_lifelog_to_items

        # 1. LLM returning 2 tasks with identical summary across different projects MUST preserve BOTH!
        class FakeMultiLLM(http.server.BaseHTTPRequestHandler):
            def log_message(self, *a): pass
            def do_POST(self):
                _ = self.rfile.read(int(self.headers.get("Content-Length") or "0"))
                payload = [
                    {"tier": "L2", "summary": "排查登录失败", "action_type": "t3_task", "project": "alpha-api", "instruction": "排查 alpha-api OAuth 回调超时", "risk": "low"},
                    {"tier": "L2", "summary": "排查登录失败", "action_type": "t3_task", "project": "gamma-web", "instruction": "排查 gamma-web 微信扫码登录报错", "risk": "low"},
                ]
                raw = json.dumps({"choices": [{"message": {"content": json.dumps(payload, ensure_ascii=False)}}]}).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

        ntfy_state = {"fail": True, "msgs": []}

        class FakeFlakyNtfy(http.server.BaseHTTPRequestHandler):
            def log_message(self, *a): pass
            def do_POST(self):
                n = int(self.headers.get("Content-Length") or "0")
                body = json.loads(self.rfile.read(n).decode("utf-8"))
                if ntfy_state["fail"]:
                    self.send_response(503)
                    self.end_headers()
                    self.wfile.write(b'{"error":"down"}')
                else:
                    ntfy_state["msgs"].append(body)
                    self.send_response(200)
                    self.end_headers()
                    self.wfile.write(b'{"id":"ok"}')

        llm_srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), FakeMultiLLM)
        ntfy_srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), FakeFlakyNtfy)
        threading.Thread(target=llm_srv.serve_forever, daemon=True).start()
        threading.Thread(target=ntfy_srv.serve_forever, daemon=True).start()
        try:
            items, err = ingest_lifelog_to_items(
                "会议纪要：两个项目登录都有问题",
                title="早会",
                source_ref={"record_id": "rec-same-sum", "source_revision": 1},
                api_base=f"http://127.0.0.1:{llm_srv.server_port}/v1",
                model="qwen-flash",
                api_key="k",
            )
            self.assertIsNone(err)
            self.assertEqual(len(items), 2)
            self.assertEqual({it.project for it in items}, {"alpha-api", "gamma-web"})
            self.assertNotEqual(items[0].dedupe_key, items[1].dedupe_key)

            with tempfile.TemporaryDirectory() as tmp:
                tmp_path = Path(tmp)
                db_path = tmp_path / "hub.db"
                outbox = tmp_path / "outbox.jsonl"
                env_file = tmp_path / "env"
                ensure_hub_api_token(env_file)
                with env_file.open("a", encoding="utf-8") as fh:
                    fh.write("HUB_PUBLIC_BASE_URL=http://100.64.0.1:8778\n")

                store = HubStore(db_path)
                store.upsert_items(items)
                notifier = HubNotifier(
                    env_file=env_file,
                    ntfy_url=f"http://127.0.0.1:{ntfy_srv.server_port}/demo-topic",
                    probe_openrayneo=False,
                )

                # 2. Mobile Step-1 while ntfy returns 503 -> persisted in pending_step2_pushes; retried on recovery; cancelled if edited!
                action_confirm(store, notifier, outbox, decision_id=1, enable_t3=True, channel="mobile_http", env_file=env_file)
                action_confirm(store, notifier, outbox, decision_id=2, enable_t3=True, channel="mobile_http", env_file=env_file)
                self.assertEqual(len(ntfy_state["msgs"]), 0)
                self.assertEqual(len(store.list_pending_step2_pushes()), 2)

                # Mac edits #2 to rev 2 while Step-2 push is pending -> #2 push MUST be cancelled automatically!
                action_update_draft(store, 2, "改版后的新指令", expected_revision=1)
                ntfy_state["fail"] = False
                rec_retry = reconcile_jobs(store, notifier, env_file=env_file)
                self.assertEqual(rec_retry["step2_pushes"]["sent"], [1])
                self.assertEqual(len(store.list_pending_step2_pushes()), 0)
                self.assertEqual(len(ntfy_state["msgs"]), 1)
                self.assertIn("#1", ntfy_state["msgs"][0]["title"])

                # 3. Interleaved concurrent reconcile_jobs: A commits `done` first; B's stale `waiting_input` arrives later -> MUST NOT regress `done` or push stale alert!
                action_confirm(
                    store, notifier, outbox, decision_id=1, expected_revision=1, expected_status="awaiting_second_confirm",
                    enable_t3=True, channel="mobile_http",
                    t3_dispatcher=lambda **kw: {"status": "dispatched", "project": "alpha-api", "thread_id": "thr-race", "link": "https://app.t3.codes/race"},
                    env_file=env_file,
                )
                ntfy_state["msgs"].clear()
                b_read_running = threading.Event()
                a_committed_done = threading.Event()

                def slow_stale_fetcher(tid: str) -> dict:
                    b_read_running.set()
                    a_committed_done.wait(timeout=5)
                    return {"ok": True, "state": "waiting_input", "summary": "过期的等待输入"}

                def fast_done_fetcher(tid: str) -> dict:
                    b_read_running.wait(timeout=5)
                    return {"ok": True, "state": "done", "summary": "已完成修复"}

                def run_b():
                    sb = HubStore(db_path)
                    try:
                        nb = HubNotifier(env_file=env_file, ntfy_url=f"http://127.0.0.1:{ntfy_srv.server_port}/demo-topic", probe_openrayneo=False)
                        reconcile_jobs(sb, nb, status_fetcher=slow_stale_fetcher, env_file=env_file)
                    finally:
                        sb.close()

                tb = threading.Thread(target=run_b)
                tb.start()
                b_read_running.wait(timeout=5)
                reconcile_jobs(store, notifier, status_fetcher=fast_done_fetcher, env_file=env_file)
                a_committed_done.set()
                tb.join(timeout=10)

                self.assertEqual(store.get_job(1)["state"], "done")
                self.assertEqual(len(ntfy_state["msgs"]), 1)
                self.assertIn("T3完成", ntfy_state["msgs"][0]["title"])
                self.assertEqual(ntfy_state["msgs"][0]["priority"], 4)
                store.close()
        finally:
            llm_srv.shutdown()
            llm_srv.server_close()
            ntfy_srv.shutdown()
            ntfy_srv.server_close()


if __name__ == "__main__":
    unittest.main()
