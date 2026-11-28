"""Tests for T3 dispatcher, anti-fatigue guardrails, draft preview cancel, high-risk 2nd confirm, and evening report."""
from __future__ import annotations

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from approval_hub import (
    HubStore,
    build_evening_report,
    parse_voice_command,
    poll_once,
    requires_second_confirm,
    sync_to_glasses,
)
from t3_dispatcher import build_task_brief, choose_model_route, dispatch_t3_task, resolve_project_path
from triage_engine import DecisionItem


class FakeGlassesClient:
    def __init__(self) -> None:
        self.todos: dict[str, dict] = {}
        self.notifs: list[tuple[str, str]] = []
        self.replies: list[tuple[str, str]] = []
        self.events: list[dict] = []
        self.epoch: str = "ep-test"
        self._next_id = 100

    def health(self):
        return {"ok": True, "bleReady": True, "rfcommConnected": True}

    def add_todo(self, title: str, important: bool = False):
        self._next_id += 1
        eid = str(self._next_id)
        self.todos[eid] = {"eventID": int(eid), "title": title, "status": 0, "syncState": "confirmed_by_readback"}
        return {"eventID": eid}

    def delete_todo(self, event_id: str):
        self.todos.pop(str(event_id), None)
        return {"deleted": True}

    def list_local_todos(self):
        return {"items": list(self.todos.values())}

    def send_notification(self, title: str, body: str, app_name: str = "RayNeoHub"):
        # Strictly mirrors OpenRayneoClient.send_notification (no **kwargs!) to catch signature mismatches (Blocker #8)
        self.notifs.append((title, body))
        return {"sent": True}

    def poll_agent_events(self, after: int = 0):
        evs = [e for e in self.events if int(e["sequence"]) > after]
        return {"epoch": self.epoch, "events": evs}

    def reply_agent_event(self, event: dict, text: str, title: str = "RayNeoHub"):
        self.replies.append((title, text))
        return {"sent": True}


class TestT3AndAntiFatigue(unittest.TestCase):
    def test_t3_routing_and_dispatch(self):
        with tempfile.TemporaryDirectory() as tmp:
            empty_env = Path(tmp) / "empty.env"
            empty_env.write_text("", encoding="utf-8")

            # Default coding tasks -> antigravity / gemini-4-neon (NO Opus!)
            self.assertEqual(choose_model_route("修复登录前端样式", env_file=empty_env), ("antigravity", "gemini-4-neon", ["thought_level=xhigh"]))
            self.assertEqual(choose_model_route("排查网关 500 并发计费 bug", env_file=empty_env), ("antigravity", "gemini-4-neon", ["thought_level=xhigh"]))
            self.assertEqual(choose_model_route("approve price print check", env_file=empty_env), ("antigravity", "gemini-4-neon", ["thought_level=xhigh"]))

            # Read-only status/progress queries -> antigravity / gemini-3.8-flash (fast Ops tier!)
            self.assertEqual(
                choose_model_route("看一下贝塔项目最新一条 git 提交是什么", env_file=empty_env),
                ("antigravity", "gemini-3.8-flash", ["thought_level=medium"]),
            )
            self.assertEqual(
                choose_model_route("查看一下贝塔那边的项目进度到什么地方了", env_file=empty_env),
                ("antigravity", "gemini-3.8-flash", ["thought_level=medium"]),
            )

            # Env override lets you switch models in 1 line without touching code
            custom_env = Path(tmp) / "custom.env"
            custom_env.write_text(
                "T3_DEFAULT_PROVIDER=codex\nT3_DEFAULT_MODEL=gpt-6.2-sol\nT3_DEFAULT_OPTION=reasoningEffort=high\n"
                "T3_OPS_PROVIDER=antigravity\nT3_OPS_MODEL=gemini-4-carbon\nT3_OPS_OPTION=thought_level=low\n",
                encoding="utf-8",
            )
            self.assertEqual(choose_model_route("排查网关 500 bug", env_file=custom_env), ("codex", "gpt-6.2-sol", ["reasoningEffort=high"]))
            self.assertEqual(choose_model_route("查一下项目进度", env_file=custom_env), ("antigravity", "gemini-4-carbon", ["thought_level=low"]))

            # Regression: unknown project MUST NOT blindly default to rayneo-hub!
            self.assertEqual(resolve_project_path("general", "明天开会同步一下进度"), ("", ""))

            brief = build_task_brief("alpha-api", "网关 500 告警", "排查上游节点 500 报错并补充单测")
            self.assertIn("TEAM_GLOBAL.md", brief)
            self.assertIn("Done-when", brief)

            calls: list[list[str]] = []

            def fake_run(cmd, input="", **kwargs):
                calls.append(cmd)
                if "send" in cmd:
                    return subprocess.CompletedProcess(
                        cmd,
                        0,
                        stdout=json.dumps({"threadId": "t-sticky-1", "runId": "run:2", "link": "https://app.t3.codes/t/sticky"}),
                        stderr="",
                    )
                return subprocess.CompletedProcess(
                    cmd,
                    0,
                    stdout=json.dumps({"threadId": "t-123", "runId": "run:1", "link": "https://app.t3.codes/t/123"}),
                    stderr="",
                )

            # Coding task -> isolated --worktree + antigravity / gemini-4-neon
            res = dispatch_t3_task(
                project="alpha-api",
                summary="网关 500 告警",
                instruction="排查网关 500 报错",
                env_file=empty_env,
                runner=fake_run,
            )
            self.assertEqual(res["status"], "dispatched")
            self.assertEqual(res["thread_id"], "t-123")
            self.assertEqual(res["provider"], "antigravity")
            self.assertEqual(res["model"], "gemini-4-neon")
            self.assertIn("--worktree", calls[-1])
            wt_idx = calls[-1].index("--worktree")
            self.assertEqual(calls[-1][wt_idx + 1], "develop")

            # Read-only Ops query WITHOUT sticky thread -> NO --worktree + gemini-3.8-flash
            res_ro1 = dispatch_t3_task(
                project="beta-client",
                summary="查贝塔进度",
                instruction="看一下贝塔最新一条 git 提交是什么",
                env_file=empty_env,
                runner=fake_run,
            )
            self.assertEqual(res_ro1["status"], "dispatched")
            self.assertEqual(res_ro1["task_mode"], "readonly_ops")
            self.assertEqual(res_ro1["model"], "gemini-3.8-flash")
            self.assertNotIn("--worktree", calls[-1])

            # Read-only Ops query WITH sticky thread -> reuses thread via `t3 thread send`!
            res_ro2 = dispatch_t3_task(
                project="beta-client",
                summary="再查贝塔进度",
                instruction="查一下贝塔最新日志",
                reuse_thread_id="t-sticky-1",
                env_file=empty_env,
                runner=fake_run,
            )
            self.assertEqual(res_ro2["status"], "dispatched")
            self.assertTrue(res_ro2["reused_thread"])
            self.assertEqual(res_ro2["thread_id"], "t-sticky-1")
            self.assertEqual(res_ro2["run_id"], "run:2")
            self.assertEqual(calls[-1][1:4], ["thread", "send", "--json"])

            # Sticky thread send failure transparently falls back to `t3 thread start` (no worktree)
            fallback_cmds: list[list[str]] = []

            def flaky_send_run(cmd, input="", **kwargs):
                fallback_cmds.append(cmd)
                if "send" in cmd:
                    return subprocess.CompletedProcess(cmd, 1, stdout="", stderr="thread not found")
                return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps({"threadId": "t-fresh", "runId": "run:1"}), stderr="")

            res_fb = dispatch_t3_task(
                project="beta-client",
                summary="查进度",
                instruction="看一下贝塔进度",
                reuse_thread_id="t-deleted",
                env_file=empty_env,
                runner=flaky_send_run,
            )
            self.assertEqual(res_fb["status"], "dispatched")
            self.assertFalse(res_fb["reused_thread"])
            self.assertEqual(res_fb["thread_id"], "t-fresh")
            self.assertEqual(len(fallback_cmds), 2)

            # Sticky thread store checks: busy guard & model change rotation
            st = HubStore(Path(tmp) / "sticky.db")
            st.record_sticky_ops_thread("beta-client", "t-s1", model_sig="antigravity/gemini-3.8-flash")
            self.assertEqual(st.get_sticky_ops_thread("beta-client", expected_model="antigravity/gemini-3.8-flash"), "t-s1")
            self.assertEqual(st.get_sticky_ops_thread("beta-client", expected_model="antigravity/gemini-4-neon"), "")
            st.close()

            # Unresolved project refuses dispatch
            needs = dispatch_t3_task(project="general", summary="随便聊两句", instruction="看看情况", env_file=empty_env, runner=fake_run)
            self.assertEqual(needs["status"], "needs_project")

            # Invalid JSON / missing threadId -> outcome_unknown (never fake dispatched!)
            bad = dispatch_t3_task(
                project="alpha-api",
                summary="测试",
                instruction="排查",
                env_file=empty_env,
                runner=lambda cmd, **kw: subprocess.CompletedProcess(cmd, 0, stdout="not-json", stderr=""),
            )
            self.assertEqual(bad["status"], "outcome_unknown")

    def test_l0_archive_and_daily_push_cap_and_circuit_breaker(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = HubStore(Path(tmp) / "hub.db")
            items = [
                DecisionItem("k0", "swato_client", "alpha-api", "review_only", "群0", "已回复", "", 2, "L0", "low"),
                DecisionItem("k1", "swato_client", "alpha-api", "wechat_reply", "群1", "常规询价", "收到", 2, "L1", "high"),
                DecisionItem("k2", "swato_client", "alpha-api", "wechat_reply", "群2", "500报错", "正在查", 1, "L2", "high"),
                DecisionItem("k3", "swato_client", "alpha-api", "wechat_reply", "群3", "退款异常", "马上核", 1, "L2", "high"),
            ]
            store.upsert_items(items)
            self.assertEqual(len(store.list_pending(limit=10, tiers=("L2", "L1"))), 3)
            self.assertEqual(len(store.list_pending(limit=10, tiers=("L2",))), 2)

            fc = FakeGlassesClient()
            res = sync_to_glasses(store, fc, {}, include_l1=False, daily_cap=1)
            self.assertEqual(len(res["pushed_todos"]), 1)
            self.assertTrue(res["capped"])
            self.assertEqual(store.daily_push_count(), 1)

            self.assertFalse(store.is_poki_breaker_open())
            store.record_poki_outcome(False)
            store.record_poki_outcome(False)
            self.assertFalse(store.is_poki_breaker_open())
            store.record_poki_outcome(False)
            self.assertTrue(store.is_poki_breaker_open())
            store.record_poki_outcome(True)
            self.assertFalse(store.is_poki_breaker_open())
            store.close()

    def test_preview_two_step_cancel_and_recycled_eventid_guard(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = HubStore(Path(tmp) / "hub.db")
            outbox = Path(tmp) / "outbox.jsonl"
            fc = FakeGlassesClient()
            store.upsert_items([
                DecisionItem("old1", "swato_client", "alpha-api", "wechat_reply", "PROJ01-未授权群", "旧待办", "旧草稿", 1, "L2", "low"),
                DecisionItem("p2", "swato_client", "alpha-api", "wechat_reply", "文件传输助手", "跟进进展", "收到，这边正在处理中。", 1, "L2", "low"),
            ])
            store.attach_glasses_todo(1, "101")
            store.attach_glasses_todo(2, "101")
            self.assertIsNone(store.get_decision(1)["glasses_todo_id"])
            self.assertEqual(store.get_decision(2)["glasses_todo_id"], "101")

            fc.todos["101"] = {"eventID": 101, "title": "#2 发:文件传输助手 跟进进展", "status": 1, "syncState": "confirmed_by_glasses"}

            poki_called = []

            def fake_poki(**kwargs):
                poki_called.append(kwargs)
                return {"sent": True}

            res1 = poll_once(
                store, fc, outbox,
                poki_device="TEST-UDID",
                poki_sender=fake_poki,
                poki_caller_factory=lambda: None,
            )
            self.assertEqual(len(poki_called), 0)
            self.assertEqual(res1["approved"][0]["decision_id"], 2)
            self.assertEqual(res1["approved"][0]["dispatch"]["status"], "awaiting_second_confirm")
            self.assertTrue(any("待发原文预览 #2" in t for t, _ in fc.notifs))
            cid = res1["approved"][0]["dispatch"]["confirm_todo_id"]
            self.assertIn("✓确认发 #2", fc.todos[cid]["title"])

            fc.events.append({
                "sequence": 1,
                "text": "取消 2",
                "identityBasis": "native_wake_self",
                "replyTarget": {"path": "/v1/assistant/native/reply", "wakeID": "w-cancel-2"},
            })
            res2 = poll_once(
                store, fc, outbox,
                poki_device="TEST-UDID",
                poki_sender=fake_poki,
                poki_caller_factory=lambda: None,
            )
            self.assertEqual(len(poki_called), 0)
            self.assertEqual(res2["dismissed"], [2])
            self.assertNotIn(cid, fc.todos)
            self.assertEqual(store.get_decision(2)["status"], "dismissed")
            store.close()

    def test_high_risk_money_reply_requires_second_confirm(self):
        self.assertEqual(parse_voice_command("确认发送 #3"), {"intent": "confirm_send", "id": 3})
        self.assertTrue(requires_second_confirm({"action_type": "wechat_reply", "summary": "报价确认", "draft_reply": "新价格0.8折"}))
        self.assertFalse(requires_second_confirm({"action_type": "wechat_reply", "summary": "常规跟进", "draft_reply": "收到正在查"}))

        with tempfile.TemporaryDirectory() as tmp:
            store = HubStore(Path(tmp) / "hub.db")
            outbox = Path(tmp) / "outbox.jsonl"
            fc = FakeGlassesClient()
            store.upsert_items([
                DecisionItem("m1", "swato_client", "alpha-api", "wechat_reply", "文件传输助手", "客户退款咨询", "确认可以安排退款到账。", 1, "L2", "high"),
            ])
            sync_res = sync_to_glasses(store, fc, {}, include_l1=False)
            tid = sync_res["pushed_todos"][0]["eventID"]
            fc.todos[tid]["status"] = 1
            fc.todos[tid]["syncState"] = "confirmed_by_glasses"

            poki_called = []

            def fake_poki(**kwargs):
                poki_called.append(kwargs)
                return {"sent": True, "audit_screenshot": "/tmp/audit.png"}

            res1 = poll_once(
                store, fc, outbox,
                poki_device="TEST-UDID",
                poki_sender=fake_poki,
                poki_caller_factory=lambda: None,
            )
            self.assertEqual(len(poki_called), 0)
            self.assertEqual(res1["approved"][0]["dispatch"]["status"], "awaiting_second_confirm")
            self.assertTrue(res1["approved"][0]["dispatch"]["high_risk"])
            cid = res1["approved"][0]["dispatch"]["confirm_todo_id"]
            self.assertTrue(cid in fc.todos)
            self.assertTrue(any("高危原文核对 #1" in t for t, _ in fc.notifs))

            fc.todos[cid]["status"] = 1
            fc.todos[cid]["syncState"] = "confirmed_by_glasses"
            res2 = poll_once(
                store, fc, outbox,
                poki_device="TEST-UDID",
                poki_sender=fake_poki,
                poki_caller_factory=lambda: None,
            )
            self.assertEqual(len(poki_called), 1)
            self.assertTrue(res2["approved"][0]["dispatch"]["sent"])
            self.assertEqual(store.get_decision(1)["execution_status"], "sent_poki")
            store.close()

    def test_evening_report_summarizes_poki_t3_and_degraded(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = HubStore(Path(tmp) / "hub.db")
            reports_dir = Path(tmp) / "reports"
            store.upsert_items([
                DecisionItem("e0", "swato_client", "alpha-api", "review_only", "闲聊群", "表情", "", 2, "L0", "low"),
                DecisionItem("e1", "swato_client", "alpha-api", "wechat_reply", "文件传输助手", "常规进展", "收到，正在处理中。", 1, "L2", "low"),
                DecisionItem("e2", "swato_client", "alpha-api", "wechat_reply", "客户群B", "故障", "正在排查。", 1, "L2", "high"),
                DecisionItem("e3", "swato_supplier", "alpha-api", "t3_task", "S供-上游", "核查调价", "核查上游倍率", 1, "L2", "low"),
            ])
            store.set_execution_result(2, "sent_poki", "/tmp/shot1.png")
            store.set_execution_result(3, "degraded_manual_draft", "ocr_timeout")
            store.set_execution_result(4, "t3_done", "已完成核查并输出报告")

            rep = build_evening_report(store, reports_dir=reports_dir)
            self.assertEqual(rep["l0_archived"], 1)
            self.assertEqual(rep["sent_poki"], 1)
            self.assertEqual(rep["dispatched_t3"], 1)
            self.assertEqual(rep["degraded_count"], 1)
            md_text = Path(rep["report_path"]).read_text(encoding="utf-8")
            self.assertIn("已代发微信明细", md_text)
            self.assertIn("T3 派单进展", md_text)
            self.assertIn("未代发 / 需人工核对", md_text)
            store.close()

    def test_external_reply_auto_reconciles_and_clears_glasses_todo(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = HubStore(Path(tmp) / "hub.db")
            fc = FakeGlassesClient()
            store.upsert_items([
                DecisionItem("r1", "swato_client", "alpha-api", "wechat_reply", "PROJ01-测试群", "客户询问进展", "收到正在查", 1, "L2", "low"),
                DecisionItem("r2", "swato_client", "alpha-api", "wechat_reply", "PROJ02-未回群", "仍未回复", "收到正在查", 1, "L2", "low"),
            ])
            sync_res = sync_to_glasses(store, fc, {}, include_l1=False)
            self.assertEqual(len(fc.todos), 2)
            todo1_id = sync_res["pushed_todos"][0]["eventID"]

            closed = store.reconcile_external_replies(["PROJ01-测试群"], fc)
            self.assertEqual(closed, [1])
            self.assertEqual(store.get_decision(1)["status"], "resolved_externally")
            self.assertNotIn(todo1_id, fc.todos)
            self.assertEqual(len(store.list_pending(limit=10, tiers=("L2",))), 1)
            store.close()


if __name__ == "__main__":
    unittest.main()
