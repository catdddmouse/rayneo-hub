"""Adversarial unit tests for the RayNeoHub <-> Grok Bot Real-Time Fast-Bus (MVP).

Verifies every P0, P1, and P2 security, atomicity, privacy, and fallback invariant
from both Claude Opus 5.5 architecture review and Codex gpt-6.2-sol diff review:
  - P0-1: HUB_API_TOKEN Bearer rejected; dedicated GROK_CALLBACK_SECRET HMAC-SHA256 required;
          isolated-secret guard rejects reusing HUB_API_TOKEN OR GROK_WEBHOOK_KEY.
  - P0-2: ZERO Grok draft/summary plaintext AND ZERO signed confirm/view URLs ever reach
          public remote push channels (ntfy/Bark/Webhook) even when PUSH_INCLUDE_DRAFT=1.
  - P0-3: Strict MVP enum-only tracks (SILENT_ARCHIVE | QUEUE_DRAFT; URGENT_L2 & AUTO_PREP_T3
          rejected); draft_reply <= 160 chars enforced; target_chat pinned from local dispatch
          and NEVER echoed in callback HTTP responses; forced two-step human confirmation.
  - P1-2/P1-3/P1-4: Persistent SQLite debouncer & permanent snapshot fingerprint dedup survive
          reopen/coalesce/failed/superseded/fallback; fast callback during `sending` succeeds;
          expired callback rejected pre-sweep (`409 event_expired`); crashed `sending` lease
          recovers atomically to `fallback` + local L1 item; failed webhook POST falls back
          atomically; concurrent double-delivery creates strictly 1 decision.
  - P1-5: Fail-closed GROK_EGRESS_CHATS re-checked RIGHT BEFORE POST (revoked events transition
          to `revoked` without sending); salted opaque chat_alias; full pre-truncation redaction
          strips sender names, URL hostnames, emails, phones, and secrets (incl. `gcb_`).
  - P1-6/P1-7/P2-1/P2-2: Shared HTTP boundary rejects `Transfer-Encoding: chunked`, duplicate
          `Content-Length`, non-ASCII headers, invalid hex signatures, and >64KB pre-read (413);
          separate unauth vs authenticated sliding-window rate limits prevent flood starvation;
          nonces are NOT burned on 404/409 failures; outbound webhook enforces HTTPS + blocks redirects.
"""
from __future__ import annotations

import hashlib
import http.server
import json
import socket
import sqlite3
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from pathlib import Path
from unittest import mock

from approval_hub import (
    _build_remote_actions_for_rows,
    _notify_job_terminal_outcome,
    action_confirm,
    action_update_draft,
    deliver_pending_step2_pushes,
    format_glasses_digest,
    requires_second_confirm,
    sync_to_glasses,
)
from grok_bus import (
    MAX_CALLBACK_BODY_BYTES,
    MAX_GROK_DRAFT_REPLY_CHARS,
    _default_webhook_poster,
    collect_and_buffer_watch_events,
    compute_canonical_signature,
    create_grok_callback_server,
    flush_due_grok_dispatches,
    redact_for_grok_egress,
    resolve_alias_salt,
    run_grok_bus_tick,
    sweep_and_fallback_expired_dispatches,
    verify_grok_callback_request,
)
from hub_logging import _redact_detail
from hub_server import create_hub_server
from hub_store import HubStore
from notifier import HubNotifier
from vip_radar import chat_alias


def _post_raw(url: str, body: bytes, headers: dict[str, str]) -> tuple[int, dict]:
    req = urllib.request.Request(url, data=body, headers=headers, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            return int(resp.status), json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        try:
            raw = exc.read().decode("utf-8", errors="replace")
        finally:
            exc.close()
        try:
            data = json.loads(raw)
        except Exception:
            data = {"raw": raw}
        return int(exc.code), data


def _raw_http_request(port: int, raw_bytes: bytes) -> tuple[int, dict]:
    with socket.create_connection(("127.0.0.1", port), timeout=5) as sock:
        sock.sendall(raw_bytes)
        sock.shutdown(socket.SHUT_WR)
        chunks: list[bytes] = []
        while True:
            part = sock.recv(4096)
            if not part:
                break
            chunks.append(part)
    resp = b"".join(chunks).decode("utf-8", errors="replace")
    head, _, body = resp.partition("\r\n\r\n")
    status_line = head.splitlines()[0] if head else "HTTP/1.0 000"
    code = int(status_line.split()[1])
    try:
        data = json.loads(body)
    except Exception:
        data = {"raw": body}
    return code, data


def _signed_headers(secret: str, *, ts: int, nonce: str, event_id: str, body: bytes) -> dict[str, str]:
    sig = compute_canonical_signature(secret, ts=ts, nonce=nonce, event_id=event_id, body_bytes=body)
    return {
        "Content-Type": "application/json; charset=utf-8",
        "X-RayNeo-Timestamp": str(ts),
        "X-RayNeo-Nonce": nonce,
        "X-RayNeo-Signature": sig,
    }


class TestGrokFastBus(unittest.TestCase):
    def _seed_sent_event(
        self,
        store: HubStore,
        *,
        target_chat: str = "PROJ101-阿尔法客户",
        project: str = "alpha-api",
        now_ts: int | None = None,
        timeout_s: int = 180,
        mark_sent: bool = True,
    ) -> str:
        t0 = int(now_ts if now_ts is not None else time.time())
        buf = store.buffer_grok_event(
            chat_key=f"swato_client:{target_chat}",
            chat_alias=chat_alias(f"swato_client:{target_chat}", salt="test_salt_123456"),
            target_chat=target_chat,
            project=project,
            source="swato_client",
            fingerprint=f"fp_{t0}_{target_chat}_{time.monotonic_ns()}",
            snippets=["接口502报错怎么回事"],
            minutes_waiting=5,
            now_ts=t0 - 90,
        )
        eid = buf["event_id"]
        claimed = store.claim_due_grok_events(debounce_s=60, max_wait_s=120, timeout_s=timeout_s, now_ts=t0)
        self.assertEqual(len(claimed), 1)
        if mark_sent:
            self.assertTrue(store.mark_grok_dispatch_sent(eid, timeout_s=timeout_s, now_ts=t0))
        return eid

    def test_p0_1_p1_6_p1_7_p2_1_auth_http_boundary_rate_limit_isolation_and_nonce_safety(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            db = root / "hub.db"
            env_file = root / "env"
            hub_token = "hub_tok_isolated_test_1234567890"
            wh_key = "wh_key_isolated_test_abcdef12345"
            cb_secret = "gcb_separate_secret_9876543210"
            env_file.write_text(
                f"HUB_API_TOKEN={hub_token}\nGROK_WEBHOOK_KEY={wh_key}\nGROK_CALLBACK_SECRET={cb_secret}\n",
                encoding="utf-8",
            )
            # Confirm hub_logging redacts gcb_* callback secrets too
            self.assertNotIn(cb_secret, _redact_detail(f"leak={cb_secret}"))

            store = HubStore(db)
            now_i = int(time.time())
            eid = self._seed_sent_event(store, now_ts=now_i)
            store.close()

            srv = create_hub_server(
                host="127.0.0.1",
                port=0,
                db_path=db,
                env_file=env_file,
                api_token=hub_token,
                grok_callback_secret=cb_secret,
                grok_webhook_key=wh_key,
                grok_unauth_rate_limit_per_min=3,
                grok_rate_limit_per_min=5,
            )
            port = srv.server_address[1]
            t = threading.Thread(target=srv.serve_forever, daemon=True)
            t.start()
            try:
                url = f"http://127.0.0.1:{port}/v1/grok/decision"
                body = json.dumps(
                    {"event_id": eid, "track": "SILENT_ARCHIVE", "summary": "已归档", "reason": "无须打扰"},
                    ensure_ascii=False,
                ).encode("utf-8")

                # 1. Raw HTTP boundary: Transfer-Encoding: chunked MUST be rejected (400)
                code, res = _raw_http_request(
                    port,
                    b"POST /v1/grok/decision HTTP/1.1\r\n"
                    b"Host: 127.0.0.1\r\n"
                    b"Transfer-Encoding: chunked\r\n"
                    b"Connection: close\r\n\r\n"
                    b"2\r\n{}\r\n0\r\n\r\n",
                )
                self.assertEqual(code, 400)
                self.assertEqual(res.get("error"), "chunked_not_supported")

                # 2. Raw HTTP boundary: duplicate Content-Length MUST be rejected (400)
                code, res = _raw_http_request(
                    port,
                    b"POST /v1/grok/decision HTTP/1.1\r\n"
                    b"Host: 127.0.0.1\r\n"
                    b"Content-Length: 2\r\n"
                    b"Content-Length: 2\r\n"
                    b"Connection: close\r\n\r\n{}",
                )
                self.assertEqual(code, 400)
                self.assertEqual(res.get("error"), "invalid_content_length")

                # 3. Pre-read >64KB payload MUST be rejected with 413
                big_body = b"x" * (MAX_CALLBACK_BODY_BYTES + 10)
                code, res = _post_raw(url, big_body, {"Content-Type": "application/json"})
                self.assertEqual(code, 413)

                # 4. Exhaust unauthenticated rate-limit bucket (3 unauth requests -> 4th hits 429)
                #    Includes HUB_API_TOKEN Bearer (P0-1), old timestamp, and tampered signature
                code, _ = _post_raw(url, body, {"Content-Type": "application/json", "Authorization": f"Bearer {hub_token}"})
                self.assertEqual(code, 401)
                old_hdrs = _signed_headers(cb_secret, ts=now_i - 360, nonce="nonce_old_0001", event_id=eid, body=body)
                code, res = _post_raw(url, body, old_hdrs)
                self.assertEqual(code, 401)
                self.assertEqual(res.get("error"), "timestamp_out_of_window")
                bad_sig_hdrs = _signed_headers(cb_secret, ts=now_i, nonce="nonce_tamp_0001", event_id=eid, body=body)
                code, res = _post_raw(url, body + b" ", bad_sig_hdrs)
                self.assertEqual(code, 401)
                self.assertEqual(res.get("error"), "invalid_signature")
                # 4th unauth request hits unauth rate limit (429)
                code, res = _post_raw(url, body, {"Content-Type": "application/json", "Authorization": f"Bearer {hub_token}"})
                self.assertEqual(code, 429)

                # 5. Codex P1-6: Unauth flood MUST NOT starve valid signed callbacks!
                #    First test non-MVP tracks (`URGENT_L2` & `AUTO_PREP_T3`) are rejected with 400 (P0-3 / P1-1)
                for bad_track in ("URGENT_L2", "AUTO_PREP_T3"):
                    bt_body = json.dumps(
                        {"event_id": eid, "track": bad_track, "summary": "x", "draft_reply": "y"},
                        ensure_ascii=False,
                    ).encode("utf-8")
                    code, res = _post_raw(
                        url,
                        bt_body,
                        _signed_headers(cb_secret, ts=now_i, nonce=f"nonce_bt_{bad_track}", event_id=eid, body=bt_body),
                    )
                    self.assertEqual(code, 400)
                    self.assertEqual(res.get("error"), "invalid_track")

                # 6. Codex P0-3: draft_reply > 160 chars MUST be rejected with 400 draft_reply_too_long
                long_draft_body = json.dumps(
                    {
                        "event_id": eid,
                        "track": "QUEUE_DRAFT",
                        "summary": "超长草稿",
                        "draft_reply": "字" * (MAX_GROK_DRAFT_REPLY_CHARS + 1),
                    },
                    ensure_ascii=False,
                ).encode("utf-8")
                code, res = _post_raw(
                    url,
                    long_draft_body,
                    _signed_headers(cb_secret, ts=now_i, nonce="nonce_long_0001", event_id=eid, body=long_draft_body),
                )
                self.assertEqual(code, 400)
                self.assertEqual(res.get("error"), "draft_reply_too_long")

                # 7. Codex P2-1: unknown_event (404) MUST NOT burn the nonce!
                ghost_eid = "evt_deadbeef12345678"
                ghost_body = json.dumps(
                    {"event_id": ghost_eid, "track": "SILENT_ARCHIVE", "summary": "ghost"},
                    ensure_ascii=False,
                ).encode("utf-8")
                reusable_nonce = "nonce_not_burned_404"
                code, res = _post_raw(
                    url,
                    ghost_body,
                    _signed_headers(cb_secret, ts=now_i, nonce=reusable_nonce, event_id=ghost_eid, body=ghost_body),
                )
                self.assertEqual(code, 404)
                self.assertEqual(res.get("error"), "unknown_event")

                # Same nonce on the REAL event succeeds (200) because 404 did NOT burn it!
                valid_hdrs = _signed_headers(cb_secret, ts=now_i, nonce=reusable_nonce, event_id=eid, body=body)
                code, res = _post_raw(url, body, valid_hdrs)
                self.assertEqual(code, 200)
                self.assertTrue(res.get("ok"))
                self.assertEqual(res.get("track"), "SILENT_ARCHIVE")

                # 8. Authenticated rate limiter triggers 429 after 5 authenticated requests (we just did 5!)
                code, res = _post_raw(url, body, valid_hdrs)
                self.assertEqual(code, 429)
                self.assertEqual(res.get("error"), "rate_limited")
            finally:
                srv.shutdown()
                srv.server_close()

            # 9. Defense-in-depth: reusing HUB_API_TOKEN OR GROK_WEBHOOK_KEY as GROK_CALLBACK_SECRET rejected (503)
            for leaked_secret in (hub_token, wh_key):
                srv_bad = create_hub_server(
                    host="127.0.0.1",
                    port=0,
                    db_path=db,
                    env_file=env_file,
                    api_token=hub_token,
                    grok_callback_secret=leaked_secret,
                    grok_webhook_key=wh_key,
                )
                port_bad = srv_bad.server_address[1]
                t2 = threading.Thread(target=srv_bad.serve_forever, daemon=True)
                t2.start()
                try:
                    code, res = _post_raw(
                        f"http://127.0.0.1:{port_bad}/v1/grok/decision",
                        b"{}",
                        {"Content-Type": "application/json"},
                    )
                    self.assertEqual(code, 503)
                    self.assertEqual(res.get("error"), "grok_secret_must_be_isolated")
                finally:
                    srv_bad.shutdown()
                    srv_bad.server_close()

    def test_p0_2_zero_grok_plaintext_or_signed_urls_over_public_ntfy(self) -> None:
        """Codex P0-2: even with PUSH_INCLUDE_DRAFT=1 + HUB_PUBLIC_BASE_URL, ZERO Grok draft/target/tokens touch ntfy."""
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            db = root / "hub.db"
            outbox = root / "outbox.jsonl"
            env_file = root / "env"
            env_file.write_text(
                "PUSH_INCLUDE_DRAFT=1\n"
                "HUB_PUBLIC_BASE_URL=https://hub.example.test\n"
                "HUB_API_TOKEN=hub_tok_secret_for_ntfy_test\n"
                "NTFY_URL=https://ntfy.sh/test-topic-never-real\n",
                encoding="utf-8",
            )
            store = HubStore(db)
            now_i = int(time.time())
            secret_chat = "PROJ999-机密客户群"
            secret_draft = "这是绝不能出现在公开ntfy里的机密报价草稿内容XYZ123"
            eid = self._seed_sent_event(store, target_chat=secret_chat, project="alpha-api", now_ts=now_i)
            applied = store.atomic_apply_grok_decision(
                event_id=eid,
                nonce="nonce_ntfy_p0_2_0001",
                track="QUEUE_DRAFT",
                summary="机密摘要ABC789",
                draft_reply=secret_draft,
                reason="测试",
                now_ts=now_i + 2,
            )
            self.assertTrue(applied["ok"])
            did = int(applied["decision_id"])
            row = store.get_decision(did)
            assert row is not None
            self.assertTrue(requires_second_confirm(row))

            # 1. format_glasses_digest(..., for_remote=True) hides summary/target even when redacted=False
            _, remote_body = format_glasses_digest({"exists": False}, [row], redacted=False, for_remote=True)
            self.assertNotIn(secret_chat, remote_body)
            self.assertNotIn("机密摘要ABC789", remote_body)
            self.assertNotIn(secret_draft, remote_body)

            # 2. _build_remote_actions_for_rows returns ZERO signed URLs for grok_triage rows
            click_url, actions = _build_remote_actions_for_rows([row], env_file)
            self.assertEqual(click_url, "")
            self.assertEqual(actions, [])

            # 3. Capture ALL remote ntfy calls across sync_to_glasses, mobile Step-1 -> deliver_pending_step2_pushes, and terminal receipt
            captured_ntfy: list[dict] = []

            def fake_ntfy(url, title, body, **kwargs):
                captured_ntfy.append({"title": title, "body": body, **kwargs})
                return {"sent": True, "status": 200}

            notifier = HubNotifier(env_file=env_file, probe_openrayneo=False)
            with mock.patch("notifier.send_ntfy_push", side_effect=fake_ntfy):
                # 3a. sync_to_glasses (Route A remote push with include_l1=True)
                sync_to_glasses(store, notifier, {"exists": False}, include_l1=True, env_file=env_file)

                # 3b. Mobile Step-1 confirm -> queues & delivers Step-2 push
                with mock.patch("approval_hub.load_allowlist", return_value={secret_chat}):
                    action_confirm(
                        store,
                        notifier,
                        outbox,
                        decision_id=did,
                        poki_device="vscreen:test",
                        channel="mobile_http",
                        env_file=env_file,
                    )
                deliver_pending_step2_pushes(store, notifier, env_file, only_decision_id=did)

                # 3c. Terminal receipt after Step-2 execution completes
                cur_armed = store.get_decision(did)
                assert cur_armed is not None
                tx_st, _, job = store.atomic_step2_approve_and_create_job(
                    decision_id=did,
                    expected_revision=int(cur_armed["revision"]),
                    channel="mobile_http",
                    executor="poki_wechat",
                )
                self.assertEqual(tx_st, "ok")
                assert job is not None
                store.update_job(int(job["id"]), state="done")
                done_job = store.get_job(int(job["id"]))
                assert done_job is not None
                _notify_job_terminal_outcome(store, notifier, None, done_job, row, env_file=env_file)

            self.assertGreaterEqual(len(captured_ntfy), 3)
            for call in captured_ntfy:
                blob = json.dumps(call, ensure_ascii=False)
                self.assertNotIn(secret_chat, blob)
                self.assertNotIn(secret_draft, blob)
                self.assertNotIn("机密摘要ABC789", blob)
                self.assertNotIn("/v1/action/", blob)
                self.assertNotIn("token=", blob)
                self.assertEqual(call.get("click_url") or "", "")
                self.assertFalse(call.get("actions"))
            store.close()

    def test_p0_3_p1_2_p1_5_target_pinning_no_target_echo_concurrent_and_fast_callback_during_sending(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            db = root / "hub.db"
            cb_secret = "gcb_concurrent_test_secret_12345"
            now_i = int(time.time())

            store = HubStore(db)
            # Leave status in `sending` (mark_sent=False) to verify fast-callback race fix (Codex P1-2)!
            eid = self._seed_sent_event(
                store,
                target_chat="PROJ101-原收件群隐私名",
                project="alpha-api",
                now_ts=now_i,
                mark_sent=False,
            )
            self.assertEqual(store.get_grok_dispatch(eid)["status"], "sending")
            store.close()

            srv = create_grok_callback_server(
                host="127.0.0.1",
                port=0,
                db_path=db,
                callback_secret=cb_secret,
            )
            port = srv.server_address[1]
            t = threading.Thread(target=srv.serve_forever, daemon=True)
            t.start()
            try:
                # Verify standalone callback server blocks non-callback routes (404)
                code_other, _ = _post_raw(f"http://127.0.0.1:{port}/v1/chat/completions", b"{}", {"Content-Type": "application/json"})
                self.assertEqual(code_other, 404)

                payload_dict = {
                    "event_id": eid,
                    "track": "QUEUE_DRAFT",
                    "target_chat": "财务总群-被注入篡改",
                    "action_type": "t3_task",
                    "summary": "客户咨询接口超时",
                    "draft_reply": "您好，这边正在排查处理，稍后同步进展。",
                    "reason": "客户等待超过5分钟",
                    "facts_found": ["已核对最新文档，限流阈值正常"],
                }
                body = json.dumps(payload_dict, ensure_ascii=False).encode("utf-8")

                results: list[tuple[int, dict]] = []
                lock = threading.Lock()

                def worker(idx: int) -> None:
                    hdrs = _signed_headers(cb_secret, ts=now_i, nonce=f"nonce_race_00{idx}", event_id=eid, body=body)
                    r = _post_raw(f"http://127.0.0.1:{port}/v1/grok/decision", body, hdrs)
                    with lock:
                        results.append(r)

                th1 = threading.Thread(target=worker, args=(1,))
                th2 = threading.Thread(target=worker, args=(2,))
                th1.start()
                th2.start()
                th1.join()
                th2.join()

                codes = sorted(r[0] for r in results)
                self.assertEqual(codes, [200, 409])
                win_resp = next(r[1] for r in results if r[0] == 200)
                # Codex P1-5: HTTP response MUST NOT echo local target_chat or full decision row!
                self.assertNotIn("PROJ101-原收件群隐私名", json.dumps(win_resp, ensure_ascii=False))
                self.assertNotIn("decision", win_resp)

                verify_store = HubStore(db)
                try:
                    # Late mark_grok_dispatch_sent after fast callback MUST NOT overwrite `decided`!
                    self.assertFalse(verify_store.mark_grok_dispatch_sent(eid, now_ts=now_i + 1))
                    self.assertEqual(verify_store.get_grok_dispatch(eid)["status"], "decided")

                    rows = verify_store.conn.execute("SELECT * FROM decisions WHERE dedupe_key = ?", (f"grok:{eid}",)).fetchall()
                    self.assertEqual(len(rows), 1)
                    dec = dict(rows[0])
                    self.assertEqual(dec["target_chat"], "PROJ101-原收件群隐私名")
                    self.assertEqual(dec["action_type"], "wechat_reply")
                    self.assertEqual(dec["source"], "grok_triage")
                    self.assertEqual(dec["risk"], "high")
                    self.assertEqual(dec["tier"], "L1")
                    self.assertTrue(requires_second_confirm(dec))
                finally:
                    verify_store.close()
            finally:
                srv.shutdown()
                srv.server_close()

    def test_p1_3_p1_4_p1_5_p2_2_debounce_redaction_revocation_lease_recovery_dedup_and_https_no_redirect(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            db = root / "hub.db"
            env_file = root / "env"
            latest = root / "latest.json"
            vip_cfg = root / "vip-radar.json"
            vip_cfg.write_text(json.dumps({"excluded_names": ["敏感私聊"]}), encoding="utf-8")

            # 0. Codex P1-5: Full pre-truncation redaction (URLs incl. hostname, email, gcb_ secret, trailing phone past char 80)
            long_sensitive = (
                "前面有一大段普通背景说明文字用来测试截断前脱敏是否彻底覆盖后半段内容"
                "以及更多上下文 https://internal.corp.secret/admin/token=abc "
                "owner@secret-company.com gcb_mysecret1234567890 13812345678"
            )
            redacted = redact_for_grok_egress(long_sensitive, max_len=80)
            self.assertLessEqual(len(redacted), 80)
            for forbidden in ("internal.corp.secret", "owner@secret-company.com", "gcb_mysecret", "13812345678"):
                self.assertNotIn(forbidden, redacted)

            # 1. Fail-closed GROK_EGRESS_CHATS (empty blocks everything)
            env_file.write_text(
                "GROK_WEBHOOK_URL=https://example.invalid/wh\n"
                "GROK_WEBHOOK_KEY=wh_key_test\n"
                "GROK_CALLBACK_SECRET=gcb_salt_seed_test_123456\n",
                encoding="utf-8",
            )
            latest.write_text(
                json.dumps(
                    {
                        "generated_at": "2026-11-29T01:00:00+08:00",
                        "urgent_clients": [
                            {
                                "display": "PROJ101-秘密客户名",
                                "last_time": "01:00",
                                "mins_ago": 2,
                                "reasons": ["新消息"],
                                "snippets": [
                                    {
                                        "sender": "张总真实姓名",
                                        "text": "联系 13812345678 邮箱 boss@secret.corp 密钥 sk-abcdef1234567890abc 查看 https://secret-host.example/x",
                                    }
                                ],
                            },
                            {
                                "display": "敏感私聊",
                                "last_time": "01:00",
                                "mins_ago": 2,
                                "reasons": ["新消息"],
                                "snippets": [{"sender": "对方", "text": "绝对不能出去"}],
                            },
                            {
                                "display": "PROJ102-寒暄群",
                                "last_time": "01:00",
                                "mins_ago": 2,
                                "reasons": ["新消息"],
                                "snippets": [{"sender": "对方", "text": "收到！"}],
                            },
                        ],
                    },
                    ensure_ascii=False,
                ),
                encoding="utf-8",
            )

            t0 = 1_760_100_000
            store = HubStore(db)
            res_closed = collect_and_buffer_watch_events(store, latest_path=latest, env_file=env_file, vip_cfg_path=vip_cfg, now_ts=t0)
            self.assertEqual(res_closed["buffered"], 0)
            self.assertGreaterEqual(res_closed["skipped_egress"], 1)

            # 2. Allowlist enabled -> buffer PROJ101, drop excluded & L0 ack-only
            env_file.write_text(
                "GROK_WEBHOOK_URL=https://example.invalid/wh\n"
                "GROK_WEBHOOK_KEY=wh_key_test\n"
                "GROK_CALLBACK_SECRET=gcb_salt_seed_test_123456\n"
                "GROK_EGRESS_CHATS=PROJ101-秘密客户名,PROJ102-寒暄群,敏感私聊\n",
                encoding="utf-8",
            )
            res_open = collect_and_buffer_watch_events(store, latest_path=latest, env_file=env_file, vip_cfg_path=vip_cfg, now_ts=t0)
            self.assertEqual(res_open["buffered"], 1)
            self.assertGreaterEqual(res_open["skipped_l0"], 1)

            # Reopen HubStore to prove debounce buffer survives restart (P1-3)
            store.close()
            store = HubStore(db)

            # Second message coalesces into same buffering row
            snap1_text = latest.read_text(encoding="utf-8")
            latest.write_text(
                json.dumps(
                    {
                        "generated_at": "2026-11-29T01:00:30+08:00",
                        "urgent_clients": [
                            {
                                "display": "PROJ101-秘密客户名",
                                "last_time": "01:00:30",
                                "mins_ago": 1,
                                "reasons": ["追问"],
                                "snippets": [{"sender": "李经理真实姓名", "text": "麻烦尽快确认一下"}],
                            }
                        ],
                    },
                    ensure_ascii=False,
                ),
                encoding="utf-8",
            )
            res_coal = collect_and_buffer_watch_events(store, latest_path=latest, env_file=env_file, vip_cfg_path=vip_cfg, now_ts=t0 + 30)
            self.assertEqual(res_coal["coalesced"], 1)

            # Codex P1-4: Replaying earlier coalesced snapshot MUST dedupe via grok_seen_fingerprints (NOT create duplicate!)
            latest.write_text(snap1_text, encoding="utf-8")
            res_dup = collect_and_buffer_watch_events(store, latest_path=latest, env_file=env_file, vip_cfg_path=vip_cfg, now_ts=t0 + 35)
            self.assertEqual(res_dup["buffered"], 0)
            self.assertEqual(res_dup["coalesced"], 0)

            # Flush due event and verify ZERO sender names / hostnames / emails / raw chat names + salted alias!
            sent_payloads: list[dict] = []

            def fake_poster(url: str, key: str, payload: dict) -> tuple[bool, str]:
                sent_payloads.append(payload)
                return True, "http_200"

            fl_early = flush_due_grok_dispatches(store, env_file=env_file, vip_cfg_path=vip_cfg, poster=fake_poster, debounce_s=60, max_wait_s=120, now_ts=t0 + 70)
            self.assertEqual(fl_early["sent"], 0)

            fl_due = flush_due_grok_dispatches(store, env_file=env_file, vip_cfg_path=vip_cfg, poster=fake_poster, debounce_s=60, max_wait_s=120, now_ts=t0 + 95)
            self.assertEqual(fl_due["sent"], 1)
            p = sent_payloads[0]
            eid1 = p["event_id"]
            raw_json = json.dumps(p, ensure_ascii=False)
            for secret_str in ("秘密客户名", "张总真实姓名", "李经理真实姓名", "13812345678", "boss@secret.corp", "sk-abcdef", "secret-host.example"):
                self.assertNotIn(secret_str, raw_json)
            # Salted alias MUST differ from unsalted chat_alias
            self.assertNotEqual(p["chat_alias"], chat_alias("swato_client:PROJ101-秘密客户名", salt=""))
            self.assertEqual(p["allowed_tracks"], ["QUEUE_DRAFT", "SILENT_ARCHIVE"])

            # 3. Codex P1-4: Callback past expires_at MUST be rejected EVEN BEFORE sweep runs (409 event_expired)
            pre_sweep_late = store.atomic_apply_grok_decision(
                event_id=eid1,
                nonce="nonce_presweep_exp1",
                track="QUEUE_DRAFT",
                summary="迟到",
                draft_reply="迟到草稿",
                now_ts=t0 + 95 + 185,
            )
            self.assertFalse(pre_sweep_late["ok"])
            self.assertEqual(pre_sweep_late["error"], "event_expired")
            self.assertEqual(pre_sweep_late["http_code"], 409)

            # Sweep transitions sent -> fallback & creates local L1 item atomically
            sw = sweep_and_fallback_expired_dispatches(store, env_file=env_file, timeout_s=180, now_ts=t0 + 95 + 185)
            self.assertEqual(sw["expired"], 1)
            self.assertEqual(len(sw["fallback_decision_ids"]), 1)
            self.assertEqual(store.get_grok_dispatch(eid1)["status"], "fallback")

            # 4. Codex P1-3: Crashed `sending` lease past lease_until recovers atomically to `fallback` + local DecisionItem!
            eid_crashed = self._seed_sent_event(store, target_chat="PROJ101-秘密客户名", now_ts=t0 + 400, mark_sent=False)
            self.assertEqual(store.get_grok_dispatch(eid_crashed)["status"], "sending")
            sw_crash = sweep_and_fallback_expired_dispatches(store, env_file=env_file, timeout_s=180, now_ts=t0 + 435)
            self.assertEqual(sw_crash["expired"], 1)
            self.assertEqual(store.get_grok_dispatch(eid_crashed)["status"], "fallback")

            # 5. Codex P1-3: Failed outbound webhook POST falls back atomically to local L1 item (no lost event!)
            buf_fail = store.buffer_grok_event(
                chat_key="swato_client:PROJ101-秘密客户名",
                chat_alias="chat_failtest",
                target_chat="PROJ101-秘密客户名",
                project="alpha-api",
                source="swato_client",
                fingerprint="fp_fail_webhook_001",
                snippets=["服务重启了吗"],
                now_ts=t0 + 500,
            )["event_id"]
            fl_fail = flush_due_grok_dispatches(
                store,
                env_file=env_file,
                vip_cfg_path=vip_cfg,
                poster=lambda u, k, pay: (False, "http_502"),
                debounce_s=60,
                now_ts=t0 + 570,
            )
            self.assertEqual(fl_fail["failed_fallback"], 1)
            row_fail = store.get_grok_dispatch(buf_fail)
            self.assertEqual(row_fail["status"], "fallback")
            self.assertGreater(int(row_fail["decision_id"]), 0)

            # 6. Codex P1-5: Revoking GROK_EGRESS_CHATS after buffering MUST block flush (`revoked`, 0 POSTs!)
            buf_rev = store.buffer_grok_event(
                chat_key="swato_client:PROJ101-秘密客户名",
                chat_alias="chat_revtest",
                target_chat="PROJ101-秘密客户名",
                project="alpha-api",
                source="swato_client",
                fingerprint="fp_revoked_001",
                snippets=["撤权后不应外发"],
                now_ts=t0 + 600,
            )["event_id"]
            env_file.write_text(
                "GROK_WEBHOOK_URL=https://example.invalid/wh\n"
                "GROK_WEBHOOK_KEY=wh_key_test\n"
                "GROK_CALLBACK_SECRET=gcb_salt_seed_test_123456\n"
                "GROK_EGRESS_CHATS=\n",
                encoding="utf-8",
            )
            rev_posts: list[dict] = []
            fl_rev = flush_due_grok_dispatches(
                store,
                env_file=env_file,
                vip_cfg_path=vip_cfg,
                poster=lambda u, k, pay: (rev_posts.append(pay) or True, "http_200"),
                debounce_s=60,
                now_ts=t0 + 670,
            )
            self.assertEqual(fl_rev["revoked"], 1)
            self.assertEqual(fl_rev["sent"], 0)
            self.assertEqual(rev_posts, [])
            self.assertEqual(store.get_grok_dispatch(buf_rev)["status"], "revoked")

            # 7. Supersede check: new due event supersedes active (unexpired) `sent`, while already-expired `sending` recovers to `fallback`!
            eid_inflight_active = self._seed_sent_event(store, target_chat="PROJ101-秘密客户名", now_ts=t0 + 700, mark_sent=True)
            buf_newer = store.buffer_grok_event(
                chat_key="swato_client:PROJ101-秘密客户名",
                chat_alias="chat_sup2",
                target_chat="PROJ101-秘密客户名",
                project="alpha-api",
                source="swato_client",
                fingerprint="fp_sup_newer_001",
                snippets=["刚刚又补充了一条"],
                now_ts=t0 + 710,
            )["event_id"]
            claimed2 = store.claim_due_grok_events(debounce_s=60, max_wait_s=120, now_ts=t0 + 780)
            self.assertEqual([c["event_id"] for c in claimed2], [buf_newer])
            self.assertEqual(store.get_grok_dispatch(eid_inflight_active)["status"], "superseded")
            store.close()

            # 8. Codex P2-2: _default_webhook_poster enforces HTTPS AND blocks redirects!
            ok_http, detail_http = _default_webhook_poster("http://127.0.0.1:9999/hook", "wh_secret", {"hello": 1})
            self.assertFalse(ok_http)
            self.assertEqual(detail_http, "webhook_requires_https")

            # Verify _NoRedirectHandler raises redirect_blocked on 302 (mocked scheme check via local redirect server)
            class _RedirHandler(http.server.BaseHTTPRequestHandler):
                def log_message(self, *a):
                    pass

                def do_POST(self):
                    self.send_response(302)
                    self.send_header("Location", "https://evil.example/steal")
                    self.end_headers()

            rsrv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _RedirHandler)
            rport = rsrv.server_address[1]
            rt = threading.Thread(target=rsrv.serve_forever, daemon=True)
            rt.start()
            try:
                from grok_bus import _NoRedirectHandler

                opener = urllib.request.build_opener(_NoRedirectHandler())
                req = urllib.request.Request(
                    f"http://127.0.0.1:{rport}/hook",
                    data=b"{}",
                    headers={"Authorization": "Bearer secret"},
                    method="POST",
                )
                with self.assertRaises(urllib.error.HTTPError) as ctx:
                    opener.open(req, timeout=5)
                try:
                    self.assertEqual(ctx.exception.code, 302)
                    self.assertEqual(ctx.exception.reason, "redirect_blocked")
                finally:
                    ctx.exception.close()
            finally:
                rsrv.shutdown()
                rsrv.server_close()

    def test_codex_r2_all_p1_and_p2_closures(self) -> None:
        """Regression coverage for every Codex Round-2 P1 & P2 finding."""
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            env_file = root / "env"
            cb_secret = "gcb_r2_callback_secret_abcdef1234"
            env_file.write_text(
                f"GROK_WEBHOOK_URL=https://example.invalid/wh\n"
                f"GROK_WEBHOOK_KEY=wh_r2_key_123456\n"
                f"GROK_CALLBACK_SECRET={cb_secret}\n"
                f"GROK_EGRESS_CHATS=PROJ202-测试群\n"
                f"PUSH_INCLUDE_DRAFT=1\n"
                f"HUB_PUBLIC_BASE_URL=https://hub.example.test\n"
                f"HUB_API_TOKEN=hub_tok_r2_123456\n"
                f"NTFY_URL=https://ntfy.sh/r2-never-real\n",
                encoding="utf-8",
            )

            # 1. P1-5: Bare domains, known sender repeated inside text, Chinese-adjacent secrets, and independent alias salt!
            self.assertNotIn("gcb_inline_1234567890", _redact_detail("密钥gcb_inline_1234567890完毕"))
            self.assertNotIn("gas_local_salt_123456", _redact_detail("盐gas_local_salt_123456完毕"))

            latest = root / "latest.json"
            vip_cfg = root / "vip-radar.json"
            vip_cfg.write_text(json.dumps({"excluded_names": []}), encoding="utf-8")
            latest.write_text(
                json.dumps(
                    {
                        "generated_at": "2026-11-29T01:40:00+08:00",
                        "urgent_clients": [
                            {
                                "display": "PROJ202-测试群",
                                "last_time": "01:40",
                                "mins_ago": 3,
                                "reasons": ["新消息"],
                                "snippets": [
                                    {
                                        "sender": "王测试员",
                                        "text": "王测试员让你看example.test，密钥gcb_inline_1234567890已发",
                                    }
                                ],
                            }
                        ],
                    },
                    ensure_ascii=False,
                ),
                encoding="utf-8",
            )
            db = root / "hub.db"
            store = HubStore(db)
            t0 = 1_760_200_000
            collect_and_buffer_watch_events(store, latest_path=latest, env_file=env_file, vip_cfg_path=vip_cfg, now_ts=t0)
            sent_payloads: list[dict] = []
            fl = flush_due_grok_dispatches(
                store,
                env_file=env_file,
                vip_cfg_path=vip_cfg,
                poster=lambda u, k, p: (sent_payloads.append(p) or True, "http_200"),
                debounce_s=60,
                now_ts=t0 + 70,
            )
            self.assertEqual(fl["sent"], 1)
            p0 = sent_payloads[0]
            blob0 = json.dumps(p0, ensure_ascii=False)
            for leak in ("王测试员", "example.test", "gcb_inline_1234567890", "PROJ202-测试群"):
                self.assertNotIn(leak, blob0)

            # Independent local-only alias salt (cannot be derived from GROK_CALLBACK_SECRET!)
            derived_from_cb = hashlib.sha256(f"alias-salt:{cb_secret}".encode("utf-8")).hexdigest()[:24]
            salt = resolve_alias_salt(env_file)
            self.assertTrue(salt.startswith("gas_"))
            self.assertNotEqual(salt, derived_from_cb)
            self.assertNotEqual(p0["chat_alias"], chat_alias("swato_client:PROJ202-测试群", salt=derived_from_cb))
            self.assertNotEqual(p0["chat_alias"], chat_alias("swato_client:PROJ202-测试群", salt=cb_secret))

            # 2. P1-3: Grok fallback DecisionItem NEVER leaks to public ntfy even with PUSH_INCLUDE_DRAFT=1!
            fb_eid = store.buffer_grok_event(
                chat_key="swato_client:PROJ202-测试群",
                chat_alias=p0["chat_alias"],
                target_chat="PROJ202-测试群",
                project="alpha-api",
                source="swato_client",
                fingerprint="fp_r2_fallback_ntfy",
                snippets=["客户机密报价问题888"],
                now_ts=t0 + 100,
            )["event_id"]
            fl_fail = flush_due_grok_dispatches(
                store,
                env_file=env_file,
                vip_cfg_path=vip_cfg,
                poster=lambda u, k, p: (False, "http_502"),
                debounce_s=60,
                now_ts=t0 + 170,
            )
            self.assertEqual(fl_fail["failed_fallback"], 1)
            fb_did = int(store.get_grok_dispatch(fb_eid)["decision_id"])
            fb_row = store.get_decision(fb_did)
            assert fb_row is not None
            self.assertEqual(fb_row["source"], "grok_fallback")
            self.assertTrue(requires_second_confirm(fb_row))
            captured_ntfy: list[dict] = []
            notifier = HubNotifier(env_file=env_file, probe_openrayneo=False)
            with mock.patch("notifier.send_ntfy_push", side_effect=lambda u, title, body, **kw: captured_ntfy.append({"title": title, "body": body, **kw}) or {"sent": True, "status": 200}):
                sync_to_glasses(store, notifier, {"exists": False}, include_l1=True, env_file=env_file)
            self.assertGreaterEqual(len(captured_ntfy), 1)
            for call in captured_ntfy:
                cblob = json.dumps(call, ensure_ascii=False)
                self.assertNotIn("PROJ202-测试群", cblob)
                self.assertNotIn("客户机密报价问题888", cblob)
                self.assertNotIn("/v1/action/", cblob)
                self.assertEqual(call.get("click_url") or "", "")
                self.assertFalse(call.get("actions"))

            # 3. P0-3: Manual revisions >160 chars on Grok/Grok-fallback items MUST be rejected!
            upd_bad = action_update_draft(store, fb_did, "字" * (MAX_GROK_DRAFT_REPLY_CHARS + 1))
            self.assertFalse(upd_bad["ok"])
            self.assertEqual(upd_bad["error"], "draft_reply_too_long")
            with mock.patch("approval_hub.load_allowlist", return_value={"PROJ202-测试群"}):
                conf_bad = action_confirm(
                    store,
                    notifier,
                    root / "outbox.jsonl",
                    decision_id=fb_did,
                    revised_draft="字" * (MAX_GROK_DRAFT_REPLY_CHARS + 1),
                    poki_device="vscreen:test",
                    env_file=env_file,
                )
            self.assertEqual(conf_bad["status"], "draft_reply_too_long")
            upd_ok = action_update_draft(store, fb_did, "字" * MAX_GROK_DRAFT_REPLY_CHARS)
            self.assertTrue(upd_ok["ok"])
            self.assertEqual(len(upd_ok["draft_reply"]), MAX_GROK_DRAFT_REPLY_CHARS)

            # 4. P1-3/P1-4: Tick sweeps expired BEFORE flush (old expired event falls back instead of superseded!)
            #    AND slow poster superseded mid-flight does NOT falsely increment `sent`!
            exp_eid = self._seed_sent_event(store, target_chat="PROJ202-测试群", now_ts=t0 + 300, timeout_s=180, mark_sent=True)
            # Exact boundary: now_ts == expires_at MUST reject callback (409 event_expired)!
            exp_at = int(store.get_grok_dispatch(exp_eid)["expires_at"])
            eq_res = store.atomic_apply_grok_decision(
                event_id=exp_eid,
                nonce="nonce_exact_eq_exp1",
                track="SILENT_ARCHIVE",
                summary="边界",
                draft_reply="",
                now_ts=exp_at,
            )
            self.assertFalse(eq_res["ok"])
            self.assertEqual(eq_res["error"], "event_expired")

            # New burst for SAME chat buffered before tick at exp_at + 10
            store.buffer_grok_event(
                chat_key="swato_client:PROJ202-测试群",
                chat_alias=p0["chat_alias"],
                target_chat="PROJ202-测试群",
                project="alpha-api",
                source="swato_client",
                fingerprint="fp_r2_after_expired",
                snippets=["又有新追问"],
                now_ts=exp_at - 70,
            )
            tick_res = run_grok_bus_tick(
                store,
                latest_path=root / "nonexistent.json",
                env_file=env_file,
                vip_cfg_path=vip_cfg,
                poster=lambda u, k, p: (True, "http_200"),
                now_ts=exp_at + 10,
            )
            self.assertEqual(tick_res["sweep"]["expired"], 1)
            self.assertEqual(store.get_grok_dispatch(exp_eid)["status"], "fallback")
            self.assertEqual(tick_res["flush"]["sent"], 1)

            # Mid-POST supersede -> truthful sent == 0, skipped_stale == 1
            store.buffer_grok_event(
                chat_key="swato_client:PROJ202-测试群",
                chat_alias=p0["chat_alias"],
                target_chat="PROJ202-测试群",
                project="alpha-api",
                source="swato_client",
                fingerprint="fp_r2_midpost_race",
                snippets=["并发竞态测试"],
                now_ts=t0 + 900,
            )

            def racing_poster(u: str, k: str, pay: dict) -> tuple[bool, str]:
                # Simulate another worker recovering the lease while this POST was slow
                store.atomic_fallback_grok_dispatch(pay["event_id"], reason="other_worker_recovered", now_ts=t0 + 975)
                return True, "http_200"

            fl_race = flush_due_grok_dispatches(
                store,
                env_file=env_file,
                vip_cfg_path=vip_cfg,
                poster=racing_poster,
                debounce_s=60,
                now_ts=t0 + 970,
            )
            self.assertEqual(fl_race["sent"], 0)
            self.assertEqual(fl_race["skipped_stale"], 1)

            # 5. P2-1: Failed 404 callback MUST NOT write/delete expired nonces!
            with store._tx():
                store.conn.execute("INSERT INTO grok_nonces(nonce, expires_at) VALUES(?, ?)", ("old_exp_nonce_keep", t0 - 10))
            r404 = store.atomic_apply_grok_decision(
                event_id="evt_00000000deadbeef",
                nonce="nonce_404_ro_check",
                track="SILENT_ARCHIVE",
                summary="x",
                draft_reply="",
                now_ts=t0 + 1000,
            )
            self.assertEqual(r404["http_code"], 404)
            still_there = store.conn.execute("SELECT 1 FROM grok_nonces WHERE nonce = 'old_exp_nonce_keep'").fetchone()
            self.assertIsNotNone(still_there)
            store.close()

            # 6. P1-3/P1-4: Legacy DB schema migration (missing lease_until/expires_at & empty grok_seen_fingerprints)
            legacy_db = root / "legacy.db"
            conn = sqlite3.connect(str(legacy_db))
            conn.executescript(
                """
                CREATE TABLE grok_dispatches (
                    event_id TEXT PRIMARY KEY,
                    chat_key TEXT NOT NULL,
                    chat_alias TEXT NOT NULL,
                    target_chat TEXT NOT NULL,
                    project TEXT NOT NULL DEFAULT 'general',
                    source TEXT NOT NULL DEFAULT 'wechat_watch',
                    fingerprint TEXT NOT NULL,
                    status TEXT NOT NULL DEFAULT 'buffering',
                    first_seen_at INTEGER NOT NULL,
                    last_seen_at INTEGER NOT NULL,
                    sent_at INTEGER NOT NULL DEFAULT 0,
                    decided_at INTEGER NOT NULL DEFAULT 0,
                    decision_id INTEGER NOT NULL DEFAULT 0,
                    payload_json TEXT NOT NULL DEFAULT '{}',
                    decision_json TEXT NOT NULL DEFAULT '',
                    error_text TEXT NOT NULL DEFAULT '',
                    updated_at TEXT NOT NULL
                );
                """
            )
            conn.execute(
                "INSERT INTO grok_dispatches VALUES('evt_11111111aaaa','swato_client:G','chat_a','G','alpha','swato_client','fp_leg_sending','sending',1000,1000,1010,0,0,'{\"snippets\":[\"a\"]}','','','2026-01-01')"
            )
            conn.execute(
                "INSERT INTO grok_dispatches VALUES('evt_22222222bbbb','swato_client:H','chat_b','H','alpha','swato_client','fp_leg_sent','sent',1000,1000,1010,0,0,'{\"snippets\":[\"b\"]}','','','2026-01-01')"
            )
            conn.execute(
                "INSERT INTO grok_dispatches VALUES('evt_33333333cccc','swato_client:I','chat_c','I','alpha','swato_client','fp_leg_done','decided',1000,1000,1010,1020,0,'{}','','','2026-01-01')"
            )
            conn.commit()
            conn.close()

            leg_store = HubStore(legacy_db)
            try:
                # Legacy timed-out `sent` row MUST be rejected BEFORE sweep
                leg_cb = leg_store.atomic_apply_grok_decision(
                    event_id="evt_22222222bbbb",
                    nonce="nonce_leg_exp_001",
                    track="SILENT_ARCHIVE",
                    summary="x",
                    draft_reply="",
                    now_ts=1300,
                )
                self.assertEqual(leg_cb["error"], "event_expired")
                self.assertEqual(leg_cb["http_code"], 409)
                # Sweep MUST recover BOTH legacy `sending` and legacy `sent` rows!
                rec = leg_store.atomic_sweep_expired_grok_dispatches(timeout_s=180, now_ts=1300)
                self.assertEqual(len(rec), 2)
                self.assertEqual(leg_store.get_grok_dispatch("evt_11111111aaaa")["status"], "fallback")
                self.assertEqual(leg_store.get_grok_dispatch("evt_22222222bbbb")["status"], "fallback")
                # Legacy fingerprint MUST be backfilled into grok_seen_fingerprints!
                dup_leg = leg_store.buffer_grok_event(
                    chat_key="swato_client:I",
                    chat_alias="chat_c",
                    target_chat="I",
                    project="alpha",
                    source="swato_client",
                    fingerprint="fp_leg_done",
                    snippets=["c"],
                    now_ts=1400,
                )
                self.assertEqual(dup_leg["action"], "duplicate")
            finally:
                leg_store.close()

            # 7. P1-7: Strict raw header checks (uppercase sig, non-ASCII whitespace, huge Content-Length, lone surrogate)
            now_real = int(time.time())
            good_body = json.dumps({"event_id": "evt_abcdef1234567890", "track": "SILENT_ARCHIVE", "summary": "ok"}).encode("utf-8")
            good_sig = compute_canonical_signature(cb_secret, ts=now_real, nonce="nonce_strict_001", event_id="evt_abcdef1234567890", body_bytes=good_body)
            # Uppercase signature rejected!
            _, err_up, code_up, _ = verify_grok_callback_request(
                cb_secret, ts_header=str(now_real), nonce_header="nonce_strict_001", sig_header=good_sig.upper(), body_bytes=good_body, now_ts=now_real
            )
            self.assertEqual((code_up, err_up), (401, "invalid_signature_format"))
            # Non-ASCII whitespace (\u00a0) rejected BEFORE strip()!
            _, err_ws, code_ws, _ = verify_grok_callback_request(
                cb_secret, ts_header=str(now_real), nonce_header="nonce_strict_001\u00a0", sig_header=good_sig, body_bytes=good_body, now_ts=now_real
            )
            self.assertEqual((code_ws, err_ws), (401, "invalid_header_encoding"))
            # Lone surrogate in JSON string rejected cleanly (400 invalid_text_encoding)!
            surr_body = b'{"event_id":"evt_abcdef1234567890","track":"SILENT_ARCHIVE","summary":"bad\\ud800"}'
            surr_sig = compute_canonical_signature(cb_secret, ts=now_real, nonce="nonce_surr_0001", event_id="evt_abcdef1234567890", body_bytes=surr_body)
            _, err_su, code_su, _ = verify_grok_callback_request(
                cb_secret, ts_header=str(now_real), nonce_header="nonce_surr_0001", sig_header=surr_sig, body_bytes=surr_body, now_ts=now_real
            )
            self.assertEqual((code_su, err_su), (400, "invalid_text_encoding"))

            # 8. P1-6: Oversized digit Content-Length (5000 digits) + slowloris concurrency while valid signed callback succeeds!
            srv_db = root / "srv.db"
            s_store = HubStore(srv_db)
            live_eid = self._seed_sent_event(s_store, target_chat="PROJ202-测试群", now_ts=now_real)
            s_store.close()
            srv = create_grok_callback_server(
                host="127.0.0.1",
                port=0,
                db_path=srv_db,
                callback_secret=cb_secret,
                read_timeout_s=0.35,
                max_workers=8,
                max_concurrent_reads=4,
            )
            port = srv.server_address[1]
            st = threading.Thread(target=srv.serve_forever, daemon=True)
            st.start()
            try:
                # 5000-digit Content-Length -> controlled 400 (no ValueError crash)
                huge_cl = b"9" * 5000
                code_cl, res_cl = _raw_http_request(
                    port,
                    b"POST /v1/grok/decision HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: " + huge_cl + b"\r\nConnection: close\r\n\r\n",
                )
                self.assertEqual(code_cl, 400)
                self.assertEqual(res_cl.get("error"), "invalid_content_length")

                # Launch 2 slowloris sockets with valid-looking headers trickling 1 byte every 0.12s (must hit total 0.35s timeout!)
                slow_codes: list[int] = []
                slow_lock = threading.Lock()
                fake_sig = "sha256=" + ("0" * 64)

                def slow_client(idx: int) -> None:
                    try:
                        with socket.create_connection(("127.0.0.1", port), timeout=3) as sk:
                            hdr = (
                                f"POST /v1/grok/decision HTTP/1.1\r\n"
                                f"Host: 127.0.0.1\r\n"
                                f"Content-Length: 50\r\n"
                                f"X-RayNeo-Timestamp: {now_real}\r\n"
                                f"X-RayNeo-Nonce: slow_nonce_00{idx}\r\n"
                                f"X-RayNeo-Signature: {fake_sig}\r\n"
                                f"Connection: close\r\n\r\n"
                            ).encode("ascii")
                            sk.sendall(hdr)
                            for _ in range(6):
                                try:
                                    sk.sendall(b"{")
                                except OSError:
                                    break
                                time.sleep(0.12)
                            data = sk.recv(4096).decode("utf-8", errors="replace")
                            line0 = data.splitlines()[0] if data else "HTTP/1.0 000"
                            with slow_lock:
                                slow_codes.append(int(line0.split()[1]))
                    except Exception:
                        with slow_lock:
                            slow_codes.append(408)

                s1 = threading.Thread(target=slow_client, args=(1,))
                s2 = threading.Thread(target=slow_client, args=(2,))
                s1.start()
                s2.start()
                time.sleep(0.08)

                # While slowloris connections are active, valid signed callback completes immediately with 200 OK!
                ok_body = json.dumps({"event_id": live_eid, "track": "SILENT_ARCHIVE", "summary": "并发正常完成"}).encode("utf-8")
                code_ok, res_ok = _post_raw(
                    f"http://127.0.0.1:{port}/v1/grok/decision",
                    ok_body,
                    _signed_headers(cb_secret, ts=now_real, nonce="nonce_concurrent_ok1", event_id=live_eid, body=ok_body),
                )
                self.assertEqual(code_ok, 200)
                self.assertTrue(res_ok.get("ok"))

                s1.join(timeout=3)
                s2.join(timeout=3)
                self.assertEqual(slow_codes, [408, 408])
            finally:
                srv.shutdown()
                srv.server_close()

    def test_codex_r3_five_micro_edge_cases(self) -> None:
        """Regression tests for all 5 Codex Round-3 findings."""
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            db = root / "hub.db"
            env_file = root / "env"
            cb_secret = "gcb_r3_secret_1234567890abcdef"
            env_file.write_text(
                f"GROK_CALLBACK_SECRET={cb_secret}\n"
                f"GROK_EGRESS_CHATS=PROJ303-单字测试\n",
                encoding="utf-8",
            )

            # 1. P1-5: Single-char sender ("王") MUST be redacted when appearing inside text!
            self.assertNotIn("王", redact_for_grok_egress("王反馈接口超时", known_names=["王"]))
            self.assertIn("[联系人]反馈接口超时", redact_for_grok_egress("王反馈接口超时", known_names=["王"]))

            # 2. P0-3: 161-char revision rejected BEFORE no-device / unlisted-allowlist early approval branches!
            store = HubStore(db)
            t0 = 1_760_300_000
            fb_eid = self._seed_sent_event(store, target_chat="PROJ303-单字测试", now_ts=t0, mark_sent=False)
            # 3. P1-3/P1-4: Callback at exact `now_ts == lease_until` on a `sending` row MUST be rejected (`409 event_expired`)!
            lease_end = int(store.get_grok_dispatch(fb_eid)["lease_until"])
            cb_at_lease = store.atomic_apply_grok_decision(
                event_id=fb_eid,
                nonce="nonce_r3_lease_eq_1",
                track="SILENT_ARCHIVE",
                summary="边界",
                draft_reply="",
                now_ts=lease_end,
            )
            self.assertFalse(cb_at_lease["ok"])
            self.assertEqual((cb_at_lease["http_code"], cb_at_lease["error"]), (409, "event_expired"))

            # Sweep into fallback DecisionItem -> verify >160 chars rejected even when poki_device=None OR target not in allowlist!
            sw = store.atomic_sweep_expired_grok_dispatches(timeout_s=180, now_ts=lease_end)
            self.assertEqual(len(sw), 1)
            did = int(sw[0]["decision_id"])
            res_no_dev = action_confirm(
                store,
                None,
                root / "outbox.jsonl",
                decision_id=did,
                poki_device=None,
                revised_draft="字" * (MAX_GROK_DRAFT_REPLY_CHARS + 1),
                env_file=env_file,
            )
            self.assertEqual(res_no_dev["status"], "draft_reply_too_long")
            self.assertEqual(store.get_decision(did)["status"], "pending")

            with mock.patch("approval_hub.load_allowlist", return_value=set()):
                res_unlisted = action_confirm(
                    store,
                    None,
                    root / "outbox.jsonl",
                    decision_id=did,
                    poki_device="vscreen:test",
                    revised_draft="字" * (MAX_GROK_DRAFT_REPLY_CHARS + 1),
                    env_file=env_file,
                )
            self.assertEqual(res_unlisted["status"], "draft_reply_too_long")
            self.assertEqual(store.get_decision(did)["status"], "pending")
            store.close()

            # 4. P2-1: Lone surrogate in facts_found[3] (past 3-item slice) MUST be rejected with 400 invalid_text_encoding!
            now_real = int(time.time())
            bad_facts_body = b'{"event_id":"evt_abcdef1234567890","track":"SILENT_ARCHIVE","summary":"ok","facts_found":["a","b","c","bad\\ud800"]}'
            bad_facts_sig = compute_canonical_signature(cb_secret, ts=now_real, nonce="nonce_r3_fact4_01", event_id="evt_abcdef1234567890", body_bytes=bad_facts_body)
            _, err_f4, code_f4, _ = verify_grok_callback_request(
                cb_secret,
                ts_header=str(now_real),
                nonce_header="nonce_r3_fact4_01",
                sig_header=bad_facts_sig,
                body_bytes=bad_facts_body,
                now_ts=now_real,
            )
            self.assertEqual((code_f4, err_f4), (400, "invalid_text_encoding"))

            # 5. P1-6: Header-stage slowloris MUST time out cleanly & release worker threads so server recovers immediately!
            srv = create_grok_callback_server(
                host="127.0.0.1",
                port=0,
                db_path=db,
                callback_secret=cb_secret,
                read_timeout_s=0.3,
                max_workers=2,
            )
            port = srv.server_address[1]
            st = threading.Thread(target=srv.serve_forever, daemon=True)
            st.start()
            try:
                # Open 2 connections stalled mid-header (fills all max_workers=2!)
                stalled_socks = []
                for _ in range(2):
                    sk = socket.create_connection(("127.0.0.1", port), timeout=2)
                    sk.sendall(b"POST /v1/grok/decision HTTP/1.1\r\nHost: 127.0.0.1\r\n")
                    stalled_socks.append(sk)
                # Wait past header_timeout_s (0.3s) so both header-stalled workers are forcefully freed!
                time.sleep(0.55)
                try:
                    # Server MUST immediately serve /health with 200 OK even while stalled clients never closed!
                    with urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=2) as resp:
                        self.assertEqual(int(resp.status), 200)
                finally:
                    for sk in stalled_socks:
                        try:
                            sk.close()
                        except OSError:
                            pass
            finally:
                srv.shutdown()
                srv.server_close()


if __name__ == "__main__":
    unittest.main()
