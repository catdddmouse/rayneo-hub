"""End-to-end automated tests for RayNeo Hub Approval & Triage flow."""
from __future__ import annotations

import http.server
import json
import sys
import tempfile
import threading
import unittest
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from approval_hub import HubStore, parse_voice_command, poll_once, sync_to_glasses
from openrayneo_client import OpenRayneoClient
from triage_engine import load_swato_watch_items, refine_with_lan_llm


class FakeBridgeState:
    def __init__(self) -> None:
        self.token = "test-secret-token"
        self.notifications: list[dict] = []
        self.todos: dict[str, dict] = {}
        self.next_todo_id = 1000
        self.agent_events: list[dict] = []
        self.replies: list[dict] = []
        self.captions_started: int = 0
        self.captions_stopped: int = 0
        self.captions_texts: list[dict] = []
        self.captions_start_configs: list[dict] = []
        self.captions_409: bool = False
        self.teleprompters: list[dict] = []
        self.teleprompter_stops: int = 0
        self.native_stops: list[dict] = []
        self.prompts_called: int = 0
        self.records: list[dict] = []
        self.derived_posts: list[dict] = []
        self.derived_store: dict[tuple[str, int], dict] = {}


def start_fake_servers(state: FakeBridgeState):
    class BridgeHandler(http.server.BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def _send(self, code: int, obj: dict):
            raw = json.dumps(obj, ensure_ascii=False).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def _read_json(self) -> dict:
            n = int(self.headers.get("Content-Length") or "0")
            if n <= 0:
                return {}
            return json.loads(self.rfile.read(n).decode("utf-8"))

        def _auth(self) -> bool:
            return self.headers.get("Authorization") == f"Bearer {state.token}"

        def do_GET(self):
            if self.path == "/health":
                return self._send(200, {"ok": True, "bleReady": True, "rfcommConnected": True})
            if not self._auth():
                return self._send(401, {"error": "unauthorized"})
            if self.path == "/v1/todos/local":
                return self._send(200, {"items": list(state.todos.values())})
            if self.path == "/v1/agent/events":
                body = self._read_json()
                after = int(body.get("after", 0))
                evs = [e for e in state.agent_events if e["sequence"] > after]
                return self._send(200, {"epoch": "ep1", "cursor": max([after] + [e["sequence"] for e in evs]), "events": evs})
            return self._send(404, {"error": "not_found"})

        def do_POST(self):
            if not self._auth():
                return self._send(401, {"error": "unauthorized"})
            body = self._read_json()
            if self.path.startswith("/v1/prompts"):
                state.prompts_called += 1
                return self._send(500, {"error": "prompts_should_not_be_used_for_hud"})
            if self.path == "/v1/captions/start":
                if state.captions_409:
                    return self._send(409, {"error": "session_busy"})
                state.captions_started += 1
                state.captions_start_configs.append(body)
                return self._send(200, {"accepted": True, "sid": f"cap-{state.captions_started}"})
            if self.path == "/v1/captions/text":
                state.captions_texts.append(body)
                return self._send(200, {"ok": True})
            if self.path == "/v1/captions/stop":
                state.captions_stopped += 1
                return self._send(200, {"stopped": True})
            if self.path == "/v1/teleprompter":
                state.teleprompters.append(body)
                return self._send(202, {"ok": True, "sent": "teleprompter", "did": body.get("did", "tp-1")})
            if self.path == "/v1/teleprompter/stop":
                state.teleprompter_stops += 1
                return self._send(202, {"ok": True, "sent": "stop"})
            if self.path == "/v1/assistant/native/stop":
                state.native_stops.append(body)
                return self._send(200, {"active": True, "capturing": False})
            if self.path == "/v1/notifications":
                state.notifications.append(body)
                return self._send(202, {"sent": True})
            if self.path == "/v1/todos":
                state.next_todo_id += 1
                eid = str(state.next_todo_id)
                state.todos[eid] = {
                    "eventID": int(eid),
                    "title": body["title"],
                    "status": 0,
                    "syncState": "confirmed_by_readback",
                    "provenance": "query_readback",
                }
                return self._send(202, {"eventID": int(eid), "readBack": True})
            if self.path == "/v1/assistant/native/reply":
                state.replies.append(body)
                return self._send(202, {"sent": True})
            if self.path == "/v1/records/query":
                # Match real OpenRayneoBridge RecordSyncController.swift:90 (`end <= from` is excluded!)
                from_ms = body.get("from")
                to_ms = body.get("to")
                rec_id = body.get("recordId")
                out = []
                for rec in state.records:
                    if rec_id and str(rec.get("id") or "") != str(rec_id):
                        continue
                    end = rec.get("endedAt")
                    if from_ms is not None and end is not None and float(end) <= float(from_ms):
                        continue
                    if to_ms is not None and end is not None and float(end) > float(to_ms):
                        continue
                    out.append(rec)
                return self._send(200, {"records": out})
            if self.path == "/v1/records/derived":
                # Match real OpenRayneoBridge RecordSyncController.swift:108-118 (strict UUID + idempotent (id, revision)!)
                raw_id = body.get("id")
                if raw_id is not None:
                    try:
                        uuid.UUID(str(raw_id))
                    except ValueError:
                        return self._send(400, {"error": f"invalid_uuid: {raw_id}"})
                did_str = str(raw_id or uuid.uuid4())
                rev_int = int(body.get("revision") or 1)
                dkey = (did_str, rev_int)
                if dkey in state.derived_store:
                    return self._send(200, state.derived_store[dkey])
                state.derived_posts.append(body)
                resp_obj = {"queued": True, "id": did_str, "revision": rev_int}
                state.derived_store[dkey] = resp_obj
                return self._send(200, resp_obj)
            return self._send(404, {"error": "not_found"})

        def do_DELETE(self):
            if not self._auth():
                return self._send(401, {"error": "unauthorized"})
            if self.path.startswith("/v1/todos/"):
                eid = self.path.rsplit("/", 1)[-1]
                state.todos.pop(eid, None)
                return self._send(200, {"deleted": True})
            return self._send(404, {"error": "not_found"})

    class LLMHandler(http.server.BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_POST(self):
            n = int(self.headers.get("Content-Length") or "0")
            _ = self.rfile.read(n)
            reply = [
                {
                    "idx": 0,
                    "summary": "PROJ测试群反馈500报错",
                    "action_type": "wechat_reply",
                    "project": "alpha-api",
                    "draft_reply": "收到，正在核查上游节点波动，约15分钟内恢复后第一时间同步。",
                    "risk": "high",
                }
            ]
            raw = json.dumps({"choices": [{"message": {"content": json.dumps(reply, ensure_ascii=False)}}]}).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

    b_srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), BridgeHandler)
    l_srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), LLMHandler)
    threading.Thread(target=b_srv.serve_forever, daemon=True).start()
    threading.Thread(target=l_srv.serve_forever, daemon=True).start()
    return b_srv, l_srv


class TestRayNeoHub(unittest.TestCase):
    def test_voice_command_parser(self):
        self.assertEqual(parse_voice_command("今天还有什么待拍板")["intent"], "summary")
        self.assertEqual(parse_voice_command("同意 3"), {"intent": "approve", "id": 3})
        self.assertEqual(parse_voice_command("发 #12"), {"intent": "approve", "id": 12})
        self.assertEqual(
            parse_voice_command("12 改成半小时后恢复再发"),
            {"intent": "approve", "id": 12, "revised_draft": "半小时后恢复"},
        )
        self.assertEqual(parse_voice_command("跳过 4"), {"intent": "dismiss", "id": 4})
        self.assertEqual(
            parse_voice_command("派给 T3 排查一下网关 500 报错"),
            {"intent": "create_t3_task", "instruction": "排查一下网关 500 报错"},
        )

    def test_end_to_end_sync_crown_and_voice_confirm(self):
        state = FakeBridgeState()
        b_srv, l_srv = start_fake_servers(state)
        try:
            with tempfile.TemporaryDirectory() as tmp:
                tmp_path = Path(tmp)
                swato_file = tmp_path / "latest.json"
                swato_file.write_text(
                    json.dumps(
                        {
                            "generated_at": "2026-11-26 02:00:00",
                            "watched_total": 125,
                            "active_total": 16,
                            "urgent_client_count": 1,
                            "urgent_supplier_count": 1,
                            "normal_count": 0,
                            "urgent_clients": [
                                {
                                    "display": "PROJ-测试客户群",
                                    "unread": 5,
                                    "last_time": "2026-11-26 01:40:00",
                                    "reasons": ["对方已发 20 分钟未回复"],
                                    "snippets": [{"time": "01:40", "sender": "客户A", "type": "text", "text": "接口刚刚报500了"}],
                                }
                            ],
                            "urgent_suppliers": [
                                {
                                    "display": "S供-测试上游",
                                    "unread": 2,
                                    "last_time": "2026-11-26 01:50:00",
                                    "reasons": ["命中关键词:倍率"],
                                    "snippets": [{"time": "01:50", "sender": "上游B", "type": "text", "text": "明天调整分组倍率"}],
                                }
                            ],
                        },
                        ensure_ascii=False,
                    ),
                    encoding="utf-8",
                )
                meta, items = load_swato_watch_items(swato_file)
                self.assertEqual(len(items), 2)
                # Supplier unified into t3_task (no dead-letter cindy_task)
                self.assertEqual(items[1].action_type, "t3_task")

                items, note = refine_with_lan_llm(items, f"http://127.0.0.1:{l_srv.server_port}/v1", "qwen3:14b")
                self.assertIsNone(note)
                self.assertEqual(items[0].summary, "PROJ测试群反馈500报错")

                store = HubStore(tmp_path / "hub.db")
                outbox = tmp_path / "approved.jsonl"
                client = OpenRayneoClient(base_url=f"http://127.0.0.1:{b_srv.server_port}", token=state.token)

                inserted = store.upsert_items(items)
                self.assertEqual(len(inserted), 2)
                self.assertEqual(len(store.upsert_items(items)), 0)

                sync_res = sync_to_glasses(store, client, meta, include_l1=True)
                self.assertEqual(len(sync_res["pushed_todos"]), 2)
                self.assertTrue(sync_res["notification_sent"])

                todo1_id = sync_res["pushed_todos"][0]["eventID"]
                state.todos[todo1_id]["status"] = 1
                state.todos[todo1_id]["syncState"] = "confirmed_by_glasses"
                state.todos[todo1_id]["provenance"] = "glasses_status"
                poll1 = poll_once(store, client, outbox)
                self.assertEqual(len(poll1["approved"]), 1)
                self.assertEqual(poll1["approved"][0]["decision_id"], 1)
                self.assertEqual(poll1["approved"][0]["decision_channel"], "glasses_todo_crown")

                # Voice dismiss #2 + voice T3 task creates a PENDING candidate (never auto-dispatches without confirmation!)
                state.agent_events.append(
                    {
                        "sequence": 1,
                        "text": "跳过 2",
                        "identityBasis": "native_wake_self",
                        "replyTarget": {"path": "/v1/assistant/native/reply", "wakeID": "w1"},
                    }
                )
                state.agent_events.append(
                    {
                        "sequence": 2,
                        "text": "派给 T3 检查 alpha 上游 500 报错",
                        "identityBasis": "native_wake_self",
                        "replyTarget": {"path": "/v1/assistant/native/reply", "wakeID": "w2"},
                    }
                )
                poll2 = poll_once(store, client, outbox)
                self.assertEqual(poll2["dismissed"], [2])
                self.assertEqual(len(poll2["approved"]), 0)
                cand = store.get_decision(3)
                self.assertIsNotNone(cand)
                self.assertEqual(cand["status"], "pending")
                self.assertEqual(cand["action_type"], "t3_task")
                self.assertEqual(cand["project"], "alpha-api")
                self.assertEqual(len(state.replies), 2)
                store.close()
        finally:
            b_srv.shutdown()
            b_srv.server_close()
            l_srv.shutdown()
            l_srv.server_close()


if __name__ == "__main__":
    unittest.main()
