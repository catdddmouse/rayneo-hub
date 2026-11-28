"""Unit tests for P0 VIP Radar (100% local privacy), cursor delta, 3-way triage, and usage stats."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import sqlite3
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from approval_hub import HubStore, handle_external_voice_command, parse_voice_command
from vip_radar import (
    add_vip_entry,
    load_vip_radar_config,
    maybe_refresh_vault_safely,
    redact_local,
)


def _build_fake_vault(base: Path, *, now_ts: int) -> None:
    (base / "contact").mkdir(parents=True, exist_ok=True)
    (base / "session").mkdir(parents=True, exist_ok=True)
    (base / "message").mkdir(parents=True, exist_ok=True)

    c = sqlite3.connect(str(base / "contact" / "contact.db"))
    c.execute("CREATE TABLE contact(username TEXT, remark TEXT, nick_name TEXT)")
    c.executemany(
        "INSERT INTO contact VALUES(?, ?, ?)",
        [
            ("wxid_chenming", "陈明-商务", "ChenMing"),
            ("wxid_zhou", "周老师", "周老师"),
            ("10001@chatroom", "S内-供应链", "阿尔法供应链"),
            ("wxid_random_stranger", "路人甲", "路人甲"),
            ("wxid_excluded", "屏蔽测试员", "屏蔽测试员"),
        ],
    )
    c.commit()
    c.close()

    s = sqlite3.connect(str(base / "session" / "session.db"))
    s.execute("CREATE TABLE SessionTable(username TEXT, unread_count INTEGER, last_timestamp INTEGER)")
    s.executemany(
        "INSERT INTO SessionTable VALUES(?, ?, ?)",
        [
            ("wxid_chenming", 1, now_ts - 60),
            ("wxid_zhou", 1, now_ts - 120),
            ("10001@chatroom", 2, now_ts - 30),
            ("wxid_random_stranger", 5, now_ts - 10),
            ("wxid_excluded", 3, now_ts - 5),
        ],
    )
    s.commit()
    s.close()

    m = sqlite3.connect(str(base / "message" / "message_0.db"))
    m.execute("CREATE TABLE Name2Id(user_name TEXT, is_session INTEGER)")
    m.executemany(
        "INSERT INTO Name2Id(rowid, user_name, is_session) VALUES(?, ?, ?)",
        [
            (1, "wxid_chenming", 1),
            (2, "wxid_self_me", 1),
            (3, "wxid_zhou", 1),
            (4, "wxid_self_replied_peer", 1),
        ],
    )

    def add_msgs(username: str, rows: list[tuple[int, int, int, int, object, object]]) -> None:
        tbl = "Msg_" + hashlib.md5(username.encode("utf-8")).hexdigest()
        m.execute(
            f"CREATE TABLE [{tbl}](local_id INTEGER, create_time INTEGER, local_type INTEGER, "
            f"real_sender_id INTEGER, message_content TEXT, compress_content TEXT)"
        )
        m.executemany(f"INSERT INTO [{tbl}] VALUES(?, ?, ?, ?, ?, ?)", rows)

    # 1. 陈明 DM with sensitive phone + key that MUST be redacted locally
    add_msgs(
        "wxid_chenming",
        [(1, now_ts - 60, 1, 1, "阿尔法报价麻烦今天确认一下，联系 13812345678 密钥 sk-abcdef1234567890", b"")],
    )
    # 2. 周老师 sends a book file XML (ZSTD-compressed when stdlib/zstandard available, else plain XML)
    book_xml = "<msg><appmsg><title>深度工作.epub</title><type>6</type></appmsg></msg>"
    book_payload: object = book_xml
    try:
        from compression import zstd as _stdlib_zstd  # Python 3.14+ (PEP 784)
        book_payload = _stdlib_zstd.compress(book_xml.encode("utf-8"))
    except Exception:
        try:
            import zstandard as _zstd  # Optional on Python 3.11-3.13
            book_payload = _zstd.ZstdCompressor().compress(book_xml.encode("utf-8"))
        except Exception:
            book_payload = book_xml
    add_msgs("wxid_zhou", [(1, now_ts - 120, 49, 3, book_payload, b"")])
    # 3. S内-供应链 group reports 502 error (should suggest AI)
    add_msgs(
        "10001@chatroom",
        [(1, now_ts - 30, 1, 1, "wxid_chenming:\n上游网关出现502报错超时，需要排查日志", b"")],
    )
    # 4. DM where WE sent the last message (real_sender_id=2 -> wxid_self_me) — MUST NOT clutter "错过了什么"!
    c2 = sqlite3.connect(str(base / "contact" / "contact.db"))
    c2.execute("INSERT INTO contact VALUES(?, ?, ?)", ("wxid_self_replied_peer", "已回VIP", "已回VIP"))
    c2.commit()
    c2.close()
    add_msgs("wxid_self_replied_peer", [(1, now_ts - 20, 1, 2, "我刚才已经回复完你了", b"")])
    # 5. Non-VIP stranger & excluded contact (MUST NEVER appear in radar!)
    add_msgs("wxid_random_stranger", [(1, now_ts - 10, 1, 0, "紧急消息请看我", b"")])
    add_msgs("wxid_excluded", [(1, now_ts - 5, 1, 0, "排除名单绝不能出现", b"")])
    m.commit()
    m.close()


class _FakeNotifier:
    active_channels = ["ntfy"]

    def __init__(self) -> None:
        self.sent: list[dict] = []

    def send_notification(self, title: str, body: str, **kwargs) -> dict:
        self.sent.append({"title": title, "body": body, **kwargs})
        return {"ok": True}


class TestVipRadarP0(unittest.TestCase):
    def test_voice_parser_vip_intents_and_question_safety(self):
        self.assertEqual(parse_voice_command("我回来了，错过了什么？"), {"intent": "vip_missed"})
        self.assertEqual(parse_voice_command("刚才谁找我了"), {"intent": "vip_missed"})
        self.assertEqual(parse_voice_command("陈明发了什么？"), {"intent": "vip_named", "target_spoken": "陈明"})
        self.assertEqual(parse_voice_command("售前群有事吗？"), {"intent": "vip_named", "target_spoken": "售前群"})
        self.assertEqual(parse_voice_command("第1条 知道了"), {"intent": "vip_triage", "action": "ack", "index": 1})
        self.assertEqual(parse_voice_command("全部知道了"), {"intent": "vip_triage", "action": "ack_all", "index": None})
        self.assertEqual(parse_voice_command("都看过了"), {"intent": "vip_triage", "action": "ack_all", "index": None})
        self.assertEqual(parse_voice_command("第二条 我来回"), {"intent": "vip_triage", "action": "remind_reply", "index": 2})
        self.assertEqual(parse_voice_command("第1条 推草稿"), {"intent": "vip_triage", "action": "remind_reply", "index": 1})
        self.assertEqual(parse_voice_command("第2条 给AI"), {"intent": "vip_triage", "action": "give_ai", "index": 2})
        self.assertEqual(parse_voice_command("第3条 交给T3"), {"intent": "vip_triage", "action": "give_ai", "index": 3})
        # Safety: questions & negations MUST NOT trigger side-effecting triage!
        self.assertEqual(parse_voice_command("第1条给AI吗？")["intent"], "unknown")
        self.assertEqual(parse_voice_command("不要第1条给AI")["intent"], "unknown")

    def test_local_redaction_and_safe_refresh_guard(self):
        out = redact_local("手机 13800138000 密钥 sk-secret1234567890 验证码 654321 链接 https://foo.bar/a?b=1")
        self.assertNotIn("13800138000", out)
        self.assertNotIn("sk-secret", out)
        self.assertNotIn("654321", out)
        self.assertIn("[手机号]", out)
        self.assertIn("[密钥]", out)
        self.assertIn("[验证码]", out)
        self.assertIn("[链接:foo.bar]", out)

        # Safe refresh guard MUST NOT invoke runner when source DB does not exist / unreadable
        called = []
        with tempfile.TemporaryDirectory() as tmp:
            res = maybe_refresh_vault_safely(
                vault_config_file=Path(tmp) / "missing.json",
                decrypt_script=Path(tmp) / "missing.py",
                runner=lambda *a, **kw: called.append(a),
            )
            self.assertFalse(res["refreshed"])
            self.assertEqual(called, [])

    def test_end_to_end_p0_radar_cursor_named_lookup_and_3way_triage(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            vault_dir = root / "vault"
            now_ts = int(time.time())
            _build_fake_vault(vault_dir, now_ts=now_ts)

            vip_cfg_path = root / "vip-radar.json"
            vip_cfg_path.write_text(
                json.dumps(
                    {
                        "max_items": 3,
                        "daily_passive_push_cap": 3,
                        "local_only_privacy": True,
                        "excluded_names": ["屏蔽测试员", "blocked_bot"],
                        "vips": [
                            {"name": "陈明-商务", "aliases": ["陈明"], "kind": "dm", "project": "alpha-api", "priority": 1},
                            {"name": "S内-供应链", "aliases": ["供应群", "阿尔法供应群"], "kind": "group", "project": "alpha-api", "priority": 1},
                            {"name": "周老师", "aliases": ["周老师"], "kind": "dm", "project": "general", "priority": 2},
                            {"name": "已回VIP", "aliases": [], "kind": "dm", "project": "general", "priority": 1},
                        ],
                    },
                    ensure_ascii=False,
                ),
                encoding="utf-8",
            )
            # Adding excluded name MUST raise
            with self.assertRaises(ValueError):
                add_vip_entry(name="屏蔽测试员", path=vip_cfg_path)

            store = HubStore(root / "hub.db")
            notifier = _FakeNotifier()

            with patch("vip_radar._load_self_wxid", return_value="wxid_self_me"):
                # 1. Missed VIP query: returns <=3 items, redacts phone/key, hides stranger & excluded & self-replied DM, includes 截至HH:MM
                r_miss = handle_external_voice_command(
                    store,
                    None,
                    "我回来了，错过了什么？",
                    vip_config_path=vip_cfg_path,
                    decrypted_dir=vault_dir,
                    swato_json=root / "none.json",
                    notifier=notifier,
                )
                self.assertTrue(r_miss["handled"])
                self.assertIn("截至", r_miss["reply"])
                self.assertNotIn("路人甲", r_miss["reply"])
                self.assertNotIn("屏蔽测试员", r_miss["reply"])
                self.assertNotIn("已回VIP", r_miss["reply"])
                self.assertNotIn("13812345678", r_miss["reply"])
                self.assertNotIn("sk-abcdef", r_miss["reply"])
                self.assertEqual(len(r_miss["items"]), 3)
                # S内-供应链 has 502 alert (ts=now-30, newest) -> ranked #1 with suggested_action=give_ai
                self.assertEqual(r_miss["items"][0]["vip_name"], "S内-供应链")
                self.assertEqual(r_miss["items"][0]["suggested_action"], "give_ai")

                # 2. Triage #1 (newest ts!) -> "第1条 给AI" arms T3 task in awaiting_second_confirm
                r_ai = handle_external_voice_command(
                    store,
                    None,
                    "第1条 给AI",
                    vip_config_path=vip_cfg_path,
                    decrypted_dir=vault_dir,
                    swato_json=root / "none.json",
                    notifier=notifier,
                )
                self.assertTrue(r_ai["handled"])
                self.assertIn("确认", r_ai["reply"])
                did = r_ai["decision_id"]
                dec = store.get_decision(did)
                self.assertEqual(dec["action_type"], "t3_task")
                self.assertEqual(dec["project"], "alpha-api")
                self.assertEqual(dec["status"], "awaiting_second_confirm")

                # 2b. Per-chat cursor check: re-querying AFTER handling #1 (newest ts) MUST STILL return older unhandled #2 and #3!
                r_mid = handle_external_voice_command(
                    store,
                    None,
                    "错过了什么",
                    vip_config_path=vip_cfg_path,
                    decrypted_dir=vault_dir,
                    swato_json=root / "none.json",
                    notifier=notifier,
                )
                self.assertEqual([it["vip_name"] for it in r_mid["items"]], ["陈明-商务", "周老师"])

                # 3. Triage #1 now (陈明-商务) -> "第1条 我来回" pushes safe draft to phone ntfy (no raw phone/key!)
                r_rep = handle_external_voice_command(
                    store,
                    None,
                    "第1条 我来回",
                    vip_config_path=vip_cfg_path,
                    decrypted_dir=vault_dir,
                    swato_json=root / "none.json",
                    notifier=notifier,
                )
                self.assertTrue(r_rep["handled"])
                self.assertTrue(r_rep["pushed"])
                self.assertEqual(len(notifier.sent), 1)
                self.assertIn("陈明-商务", notifier.sent[0]["title"])
                self.assertNotIn("13812345678", notifier.sent[0]["body"])

                # 4. Clear remaining (#2 周老师 ZSTD book file) via "全部知道了"
                r_ack = handle_external_voice_command(
                    store,
                    None,
                    "全部知道了",
                    vip_config_path=vip_cfg_path,
                    decrypted_dir=vault_dir,
                    swato_json=root / "none.json",
                    notifier=notifier,
                )
                self.assertTrue(r_ack["handled"])
                self.assertIn("不再重复报", r_ack["reply"])

                # 5. Re-query "错过了什么" -> all per-chat cursors advanced -> clean empty delta!
                r_miss2 = handle_external_voice_command(
                    store,
                    None,
                    "错过了什么",
                    vip_config_path=vip_cfg_path,
                    decrypted_dir=vault_dir,
                    swato_json=root / "none.json",
                    notifier=notifier,
                )
                self.assertEqual(r_miss2["items"], [])
                self.assertIn("暂无新动态", r_miss2["reply"])

                # 6. Named VIP query ("周老师发了什么") decodes ZSTD XML & extracts book title `[文件:深度工作.epub]`!
                r_jin = handle_external_voice_command(
                    store,
                    None,
                    "周老师发了什么？",
                    vip_config_path=vip_cfg_path,
                    decrypted_dir=vault_dir,
                    swato_json=root / "none.json",
                    notifier=notifier,
                )
                self.assertTrue(r_jin["handled"])
                self.assertIn("深度工作.epub", r_jin["reply"])

                # 7. Non-VIP stranger query -> strictly refused!
                r_stranger = handle_external_voice_command(
                    store,
                    None,
                    "路人甲发了什么",
                    vip_config_path=vip_cfg_path,
                    decrypted_dir=vault_dir,
                    swato_json=root / "none.json",
                    notifier=notifier,
                )
                self.assertIn("不在VIP名单", r_stranger["reply"])

                # 8. Usage stats recorded all P0 interactions cleanly
                stats = store.usage_stats(days=14)
                self.assertEqual(stats["counts"].get("radar_missed"), 3)
                self.assertEqual(stats["counts"].get("radar_named"), 2)
                self.assertEqual(stats["counts"].get("triage_give_ai"), 1)
                self.assertEqual(stats["counts"].get("triage_remind_reply"), 1)
                self.assertEqual(stats["counts"].get("triage_ack_all"), 1)
            store.close()


if __name__ == "__main__":
    unittest.main()
