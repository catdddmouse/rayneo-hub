"""Unit tests for external Feishu + Grok meeting sync and concise (~100-char) glasses brief."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from approval_hub import HubStore, handle_external_voice_command, parse_voice_command
from external_sync import (
    build_spoken_brief,
    compact_spoken_text,
    sync_feishu_tasks,
    sync_grok_meeting_todos,
    write_unified_brief,
)
from triage_engine import DecisionItem


def _cp(stdout: str, rc: int = 0, stderr: str = "") -> subprocess.CompletedProcess[str]:
    return subprocess.CompletedProcess(args=["mock"], returncode=rc, stdout=stdout, stderr=stderr)


class TestExternalSyncAndSpokenBrief(unittest.TestCase):
    def test_compact_spoken_text_strips_markdown_and_caps_100_chars(self):
        raw = (
            "project: delta-app\n"
            "date: 2026-11-27\n"
            "## 今日会议纪要\n"
            "- **定稿**：德尔塔官网二维码与微信下载页已验证 https://example.com/long\n"
            "- **待办**：明天前确认腾讯云短信模板审核状态，并通知前端把按钮文案改短一点方便手机端一屏显示完整内容不要折行太多超过一百字"
        )
        out = compact_spoken_text(raw, max_chars=100)
        self.assertLessEqual(len(out), 100)
        self.assertNotIn("project:", out)
        self.assertNotIn("https://", out)
        self.assertNotIn("**", out)
        self.assertIn("德尔塔官网二维码", out)

    def test_feishu_sync_filters_7d_window_and_reconciles_completed(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = HubStore(Path(tmp) / "hub.db")
            now = datetime(2026, 11, 27, 23, 0, tzinfo=timezone(timedelta(hours=8)))
            payload_1 = {
                "ok": True,
                "data": {
                    "has_more": False,
                    "items": [
                        # Recent + due tomorrow -> L2, included
                        {
                            "guid": "g-recent-1",
                            "summary": "德尔塔腾讯云短信材料复核",
                            "created_at": "2026-11-27T09:57:19+08:00",
                            "due_at": "2026-11-28T18:00:00+08:00",
                            "completed": False,
                            "url": "https://feishu.cn/task/1",
                        },
                        # Old task with no near due date -> filtered out (anti-bloat)
                        {
                            "guid": "g-old-2",
                            "summary": "去年历史陈旧待办不要进眼镜",
                            "created_at": "2026-09-01T09:00:00+08:00",
                            "due_at": "2026-09-10T18:00:00+08:00",
                            "completed": False,
                        },
                    ],
                },
            }
            res1 = sync_feishu_tasks(
                store,
                runner=lambda cmd, timeout: _cp(json.dumps(payload_1, ensure_ascii=False)),
                now=now,
                lark_bin="/usr/bin/true",
            )
            self.assertTrue(res1["ok"])
            self.assertEqual(res1["inserted"], 1)
            self.assertEqual(res1["window_selected"], 1)
            rows = store.list_pending(limit=10)
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0]["project"], "delta-app")
            self.assertEqual(rows[0]["action_type"], "review_only")
            self.assertEqual(rows[0]["tier"], "L2")

            # Now g-recent-1 is completed in Feishu -> auto-reconciled
            payload_2 = {"ok": True, "data": {"has_more": False, "items": []}}
            res2 = sync_feishu_tasks(
                store,
                runner=lambda cmd, timeout: _cp(json.dumps(payload_2, ensure_ascii=False)),
                now=now,
                lark_bin="/usr/bin/true",
            )
            self.assertEqual(len(res2["resolved"]), 1)
            self.assertEqual(store.get_decision(rows[0]["id"])["status"], "resolved_externally")
            store.close()

    def test_grok_bus_meeting_sync_updates_and_never_resurrects_dismissed(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = HubStore(Path(tmp) / "hub.db")
            issues_1 = [
                {
                    "number": 99,
                    "title": "11-27 贝塔产品周会",
                    "body": "project: beta-client\n\n拍板：2.2 版本明天先提审测试包，Owner 需要确认 Apple 证书续签并同步测试群。",
                    "updatedAt": "2026-11-27T14:00:00Z",
                    "url": "https://github.com/example-org/meeting-bus/issues/99",
                    "labels": [{"name": "meeting-todo"}],
                }
            ]
            r1 = sync_grok_meeting_todos(
                store,
                runner=lambda cmd, timeout: _cp(json.dumps(issues_1, ensure_ascii=False)),
                gh_bin="/usr/bin/true",
            )
            self.assertTrue(r1["ok"])
            self.assertEqual(r1["inserted"], 1)
            row = store.list_pending(limit=5)[0]
            self.assertEqual(row["source"], "meeting_grok")
            self.assertEqual(row["project"], "beta-client")
            self.assertEqual(row["action_type"], "review_only")
            self.assertLessEqual(len(row["draft_reply"]), 110)

            # Update body while still pending -> refreshes cleanly
            issues_1[0]["body"] = "project: beta-client\n\n最新拍板：已改为后天提审，只需盯紧 Apple 续签。"
            issues_1[0]["updatedAt"] = "2026-11-27T15:00:00Z"
            r2 = sync_grok_meeting_todos(
                store,
                runner=lambda cmd, timeout: _cp(json.dumps(issues_1, ensure_ascii=False)),
                gh_bin="/usr/bin/true",
            )
            self.assertEqual(r2["updated"], 1)
            self.assertIn("后天提审", store.get_decision(row["id"])["draft_reply"])

            # Dismiss on glasses -> next sync MUST NOT resurrect it
            store.conn.execute("UPDATE decisions SET status = 'dismissed' WHERE id = ?", (row["id"],))
            r3 = sync_grok_meeting_todos(
                store,
                runner=lambda cmd, timeout: _cp(json.dumps(issues_1, ensure_ascii=False)),
                gh_bin="/usr/bin/true",
            )
            self.assertEqual(r3["inserted"], 0)
            self.assertEqual(r3["updated"], 0)
            self.assertEqual(store.get_decision(row["id"])["status"], "dismissed")
            store.close()

    def test_voice_summary_intents_and_100char_spoken_brief(self):
        # Voice command classification
        self.assertEqual(parse_voice_command("会议总结"), {"intent": "summary", "scope": "meeting"})
        self.assertEqual(parse_voice_command("今天会议录音有什么待办？"), {"intent": "summary", "scope": "meeting"})
        self.assertEqual(parse_voice_command("飞书待办有哪些"), {"intent": "summary", "scope": "feishu"})
        self.assertEqual(parse_voice_command("德尔塔进度怎么样？"), {"intent": "summary", "scope": "project", "project": "delta-app"})
        self.assertEqual(parse_voice_command("alpha有哪些待办"), {"intent": "summary", "scope": "project", "project": "alpha-api"})
        self.assertEqual(parse_voice_command("待办汇总"), {"intent": "summary", "scope": "all"})
        self.assertEqual(parse_voice_command("今日简报"), {"intent": "summary", "scope": "all"})
        self.assertEqual(parse_voice_command("已完成"), {"intent": "cancel_focused"})
        # Open-domain Q&A MUST NOT be hijacked
        self.assertEqual(parse_voice_command("帮我总结一下量子力学的基本原理")["intent"], "unknown")

        with tempfile.TemporaryDirectory() as tmp:
            store = HubStore(Path(tmp) / "hub.db")
            store.upsert_items(
                [
                    DecisionItem(
                        dedupe_key="grok-bus-101",
                        source="meeting_grok",
                        project="delta-app",
                        action_type="review_only",
                        target_chat="会议:德尔塔定稿",
                        summary="德尔塔官网定稿会",
                        draft_reply="敲定德尔塔落地页周五上线，需确认短信模板审核与下载二维码测试。",
                        priority=1,
                        tier="L2",
                        risk="low",
                    ),
                    DecisionItem(
                        dedupe_key="t3-alpha-1",
                        source="t3_brief",
                        project="alpha-api",
                        action_type="review_only",
                        target_chat="alpha-api",
                        summary="PR #1302 待合并确认",
                        draft_reply="PR #1302 待确认合并",
                        priority=1,
                        tier="L2",
                        risk="low",
                    ),
                    # Two duplicate rows for same WeChat chat -> deduped to 1 in brief
                    DecisionItem(
                        dedupe_key="wx-dup-1",
                        source="swato_client",
                        project="alpha-api",
                        action_type="wechat_reply",
                        target_chat="PROJ03-星火",
                        summary="咨询模型超时",
                        draft_reply="收到正在查",
                        priority=1,
                        tier="L2",
                        risk="low",
                    ),
                    DecisionItem(
                        dedupe_key="wx-dup-2",
                        source="swato_client",
                        project="alpha-api",
                        action_type="wechat_reply",
                        target_chat="PROJ03-星火",
                        summary="再次确认模型超时",
                        draft_reply="已恢复",
                        priority=1,
                        tier="L2",
                        risk="low",
                    ),
                ]
            )

            all_res = handle_external_voice_command(store, None, "待办汇总")
            self.assertTrue(all_res["handled"])
            self.assertLessEqual(len(all_res["reply"]), 130)
            self.assertIn("今日待办共3项", all_res["reply"])
            self.assertIn("会议1项", all_res["reply"])
            self.assertIn("微信待回1个", all_res["reply"])

            mtg_res = handle_external_voice_command(store, None, "会议总结")
            self.assertTrue(mtg_res["handled"])
            self.assertLessEqual(len(mtg_res["reply"]), 125)
            self.assertIn("德尔塔落地页周五上线", mtg_res["reply"])

            xm_res = handle_external_voice_command(store, None, "德尔塔进度")
            self.assertTrue(xm_res["handled"])
            self.assertIn("DeltaApp待办共1项", xm_res["reply"])

            brief = write_unified_brief(store, Path(tmp) / "reports")
            self.assertTrue(Path(brief["md_path"]).exists())
            self.assertTrue(Path(brief["json_path"]).exists())
            self.assertEqual(brief["total"], 3)
            store.close()


if __name__ == "__main__":
    unittest.main()
