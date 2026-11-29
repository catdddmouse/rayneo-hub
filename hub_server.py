"""Lightweight authenticated HTTP server for RayNeoHub (Android/iOS/Glasses + Tailscale/LAN).

Hardened token invariants (GPT diff-review closure):
  - Confirm tokens bind (decision_id, revision, action, expected_status, exp) -> replaying a Step-1 button
    can NEVER execute Step 2!
  - View, set-project, confirm, and cancel endpoints strictly verify token revision and return HTTP 409
    with ZERO freshly minted action buttons when stale.
  - Batch view endpoint (`/v1/action/batch`) gives multi-item Android ntfy digests an actionable mobile entry.
"""
from __future__ import annotations

import argparse
import base64
import fcntl
import hashlib
import hmac
import html
import http.server
import json
import os
import secrets
import sys
import threading
import time
import urllib.parse
from pathlib import Path
from typing import Any

from approval_hub import (
    DEFAULT_DB,
    DEFAULT_OUTBOX,
    HubStore,
    _resolve_llm_config,
    action_cancel,
    action_confirm,
    action_update_project,
    build_board_snapshot,
    handle_external_voice_command,
    ingest_lifelog_text,
)
from hub_config import get_known_projects
from grok_bus import (
    BoundedThreadingHTTPServer,
    DEFAULT_AUTH_RATE_LIMIT_PER_MIN,
    DEFAULT_READ_TIMEOUT_S,
    DEFAULT_UNAUTH_RATE_LIMIT_PER_MIN,
    HeaderDeadlineHTTPRequestHandler,
    SlidingWindowRateLimiter,
    read_and_handle_grok_http_post,
    resolve_grok_webhook_config,
)
from hub_logging import log_event
from notifier import HubNotifier
from openrayneo_client import DEFAULT_ENV_FILE, get_config
from triage_engine import open_llm_url


def ensure_hub_api_token(env_file: Path = DEFAULT_ENV_FILE) -> str:
    """Atomically return or generate HUB_API_TOKEN with strict 0600 file permissions (serialized via flock)."""
    existing = get_config("HUB_API_TOKEN", "", env_file)
    if existing:
        return existing
    env_file.parent.mkdir(parents=True, exist_ok=True)
    lock_path = env_file.parent / f".{env_file.name}.lock"
    with lock_path.open("a+", encoding="utf-8") as lock_fh:
        fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX)
        try:
            existing = get_config("HUB_API_TOKEN", "", env_file)
            if existing:
                return existing
            token = secrets.token_urlsafe(32)
            fd = os.open(str(env_file), os.O_CREAT | os.O_RDWR, 0o600)
            try:
                os.fchmod(fd, 0o600)
                with os.fdopen(fd, "r+", encoding="utf-8") as fh:
                    content = fh.read()
                    prefix = "\n" if (content and not content.endswith("\n")) else ""
                    fh.seek(0, os.SEEK_END)
                    fh.write(f"{prefix}HUB_API_TOKEN={token}\n")
                    fh.flush()
                    os.fsync(fh.fileno())
            except Exception:
                raise
            return token
        finally:
            fcntl.flock(lock_fh.fileno(), fcntl.LOCK_UN)


def sign_action_token(
    secret: str,
    *,
    decision_id: int,
    revision: int,
    action: str,
    expected_status: str = "",
    ttl_s: int = 7200,
    now_ts: int | None = None,
) -> str:
    """Create a compact HMAC-SHA256 signed token bound strictly to (decision_id, revision, action, expected_status, exp)."""
    exp = int(now_ts if now_ts is not None else time.time()) + max(60, int(ttl_s))
    payload = f"{decision_id}:{revision}:{action}:{expected_status}:{exp}".encode("utf-8")
    sig = hmac.new(secret.encode("utf-8"), payload, hashlib.sha256).digest()[:16]
    raw = payload + b"." + base64.urlsafe_b64encode(sig).rstrip(b"=")
    return base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")


def verify_action_token(
    secret: str,
    token: str,
    *,
    expected_action: str | None = None,
    now_ts: int | None = None,
) -> dict[str, Any] | None:
    """Verify HMAC signature, expiration, and optional action binding using constant-time comparison."""
    if not secret or not token:
        return None
    try:
        pad = "=" * ((4 - len(token) % 4) % 4)
        raw = base64.urlsafe_b64decode(token + pad)
        payload, sig_b64 = raw.rsplit(b".", 1)
        expected_sig = base64.urlsafe_b64encode(
            hmac.new(secret.encode("utf-8"), payload, hashlib.sha256).digest()[:16]
        ).rstrip(b"=")
        if not hmac.compare_digest(sig_b64, expected_sig):
            return None
        did_s, rev_s, act, exp_status, exp_s = payload.decode("utf-8").split(":", 4)
        now = int(now_ts if now_ts is not None else time.time())
        if now > int(exp_s):
            return None
        if expected_action and act != expected_action:
            return None
        return {
            "decision_id": int(did_s),
            "revision": int(rev_s),
            "action": act,
            "expected_status": exp_status,
            "exp": int(exp_s),
        }
    except Exception:
        return None


def sign_batch_token(
    secret: str,
    items: list[tuple[int, int]],
    *,
    ttl_s: int = 7200,
    now_ts: int | None = None,
) -> str:
    """Sign a compact token listing exact (decision_id, revision) pairs for an Android batch digest."""
    exp = int(now_ts if now_ts is not None else time.time()) + max(60, int(ttl_s))
    pairs = ",".join(f"{int(d)}-{int(r)}" for d, r in items[:8])
    payload = f"batch:{pairs}:{exp}".encode("utf-8")
    sig = hmac.new(secret.encode("utf-8"), payload, hashlib.sha256).digest()[:16]
    raw = payload + b"." + base64.urlsafe_b64encode(sig).rstrip(b"=")
    return base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")


def verify_batch_token(
    secret: str,
    token: str,
    *,
    now_ts: int | None = None,
) -> list[tuple[int, int]] | None:
    if not secret or not token:
        return None
    try:
        pad = "=" * ((4 - len(token) % 4) % 4)
        raw = base64.urlsafe_b64decode(token + pad)
        payload, sig_b64 = raw.rsplit(b".", 1)
        expected_sig = base64.urlsafe_b64encode(
            hmac.new(secret.encode("utf-8"), payload, hashlib.sha256).digest()[:16]
        ).rstrip(b"=")
        if not hmac.compare_digest(sig_b64, expected_sig):
            return None
        tag, pairs_s, exp_s = payload.decode("utf-8").split(":", 2)
        if tag != "batch":
            return None
        now = int(now_ts if now_ts is not None else time.time())
        if now > int(exp_s):
            return None
        pairs: list[tuple[int, int]] = []
        for part in pairs_s.split(","):
            if "-" in part:
                d_s, r_s = part.split("-", 1)
                pairs.append((int(d_s), int(r_s)))
        return pairs
    except Exception:
        return None


def build_ntfy_actions_for_decision(
    *,
    base_url: str,
    secret: str,
    decision_id: int,
    revision: int,
    status: str,
) -> tuple[str, list[dict[str, Any]]]:
    """Build click URL + native Android ntfy action buttons bound strictly to (decision_id, revision, status)."""
    base = base_url.strip().rstrip("/")
    if not base or not secret:
        return "", []
    view_tok = sign_action_token(secret, decision_id=decision_id, revision=revision, action="view", expected_status=status)
    confirm_tok = sign_action_token(secret, decision_id=decision_id, revision=revision, action="confirm", expected_status=status)
    cancel_tok = sign_action_token(secret, decision_id=decision_id, revision=revision, action="cancel", expected_status=status)
    click_url = f"{base}/v1/action/view?token={view_tok}"
    confirm_label = "✓ 二次发出" if status == "awaiting_second_confirm" else "✓ 预览确认"
    actions = [
        {
            "action": "http",
            "label": confirm_label,
            "url": f"{base}/v1/action/confirm?token={confirm_tok}",
            "method": "POST",
            "clear": True,
        },
        {
            "action": "http",
            "label": "✗ 跳过",
            "url": f"{base}/v1/action/cancel?token={cancel_tok}",
            "method": "POST",
            "clear": True,
        },
        {
            "action": "view",
            "label": "核对详情",
            "url": click_url,
        },
    ]
    return click_url, actions


def build_ntfy_actions_for_batch(
    *,
    base_url: str,
    secret: str,
    rows: list[dict[str, Any]],
) -> tuple[str, list[dict[str, Any]]]:
    """Build actionable mobile batch view URL + button when a digest carries 2..4 items."""
    base = base_url.strip().rstrip("/")
    if not base or not secret or not rows:
        return "", []
    if len(rows) == 1:
        r = rows[0]
        return build_ntfy_actions_for_decision(
            base_url=base,
            secret=secret,
            decision_id=int(r["id"]),
            revision=int(r.get("revision") or 1),
            status=str(r["status"]),
        )
    pairs = [(int(r["id"]), int(r.get("revision") or 1)) for r in rows[:4]]
    btok = sign_batch_token(secret, pairs)
    click_url = f"{base}/v1/action/batch?token={btok}"
    actions = [{"action": "view", "label": f"打开批次({len(pairs)}条)", "url": click_url}]
    return click_url, actions


def _render_stale_html(title: str, detail: str) -> str:
    return f"""<!doctype html>
<html lang="zh-CN"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>{html.escape(title)}</title>
<style>body{{font-family:-apple-system,sans-serif;background:#0f172a;color:#e2e8f0;padding:24px;}}
.box{{max-width:480px;margin:0 auto;background:#1e293b;border-radius:12px;padding:18px;border:1px solid #b45309;}}</style>
</head><body><div class="box"><h3>{html.escape(title)}</h3><p>{html.escape(detail)}</p></div></body></html>"""


def _render_mobile_view(row: dict[str, Any], secret: str, message: str = "") -> str:
    did = int(row["id"])
    rev = int(row.get("revision") or 1)
    status = str(row["status"])
    actionable = status in ("pending", "awaiting_second_confirm")

    action_label = "微信代发" if row["action_type"] == "wechat_reply" else ("T3 派单" if row["action_type"] == "t3_task" else "仅查看")
    confirm_btn = "✓ 二次确认并执行" if status == "awaiting_second_confirm" else "✓ 第一步：预览确认"

    proj_form = ""
    controls = ""
    if actionable:
        confirm_tok = sign_action_token(secret, decision_id=did, revision=rev, action="confirm", expected_status=status)
        cancel_tok = sign_action_token(secret, decision_id=did, revision=rev, action="cancel", expected_status=status)
        if row["action_type"] == "t3_task":
            proj_tok = sign_action_token(secret, decision_id=did, revision=rev, action="set_project", expected_status=status)
            project_options = "".join(
                f'<option value="{html.escape(p)}" {"selected" if p == row["project"] else ""}>{html.escape(p)}</option>'
                for p in ("general",) + get_known_projects()
            )
            proj_form = f"""
            <form method="POST" action="/v1/action/set-project?token={proj_tok}" style="margin:12px 0;display:flex;gap:8px;">
              <select name="project" style="flex:1;padding:10px;border-radius:8px;background:#1e293b;color:#f8fafc;border:1px solid #334155;">
                {project_options}
              </select>
              <button type="submit" style="padding:10px 14px;border-radius:8px;background:#334155;color:#fff;border:0;">切换项目</button>
            </form>
            """
        controls = f"""
        <div class="row">
          <form method="POST" action="/v1/action/cancel?token={cancel_tok}&html=1" style="flex:1;"><button class="no">✗ 跳过</button></form>
          <form method="POST" action="/v1/action/confirm?token={confirm_tok}&html=1" style="flex:1;"><button class="ok">{confirm_btn}</button></form>
        </div>
        """
    banner = f'<div style="padding:10px;border-radius:8px;background:#1e3a8a;margin-bottom:12px;">{html.escape(message)}</div>' if message else ""
    return f"""<!doctype html>
<html lang="zh-CN"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>RayNeo Hub #{did}</title>
<style>
body{{font-family:-apple-system,BlinkMacSystemFont,"Segoe UI",sans-serif;background:#0f172a;color:#e2e8f0;margin:0;padding:16px;}}
.card{{max-width:520px;margin:0 auto;background:#1e293b;border-radius:14px;padding:18px;border:1px solid #334155;}}
.meta{{font-size:13px;color:#94a3b8;margin-bottom:8px;}}
.draft{{background:#0f172a;padding:12px;border-radius:10px;white-space:pre-wrap;line-height:1.5;margin:10px 0;}}
.row{{display:flex;gap:10px;margin-top:14px;}}
button{{flex:1;padding:13px;border-radius:10px;border:0;font-size:15px;font-weight:600;cursor:pointer;}}
.ok{{background:#16a34a;color:#fff;}} .no{{background:#dc2626;color:#fff;}}
</style></head><body><div class="card">
{banner}
<div class="meta">#{did} · rev {rev} · {html.escape(action_label)} · 项目: <b>{html.escape(str(row["project"]))}</b> · 状态: {html.escape(status)}</div>
<h3 style="margin:6px 0;">{html.escape(str(row["target_chat"]))}</h3>
<div class="meta">摘要：{html.escape(str(row["summary"]))}</div>
<div class="draft">{html.escape(str(row["draft_reply"]))}</div>
{proj_form}
{controls}
</div></body></html>"""


def _render_batch_view(rows: list[tuple[dict[str, Any], bool]], secret: str) -> str:
    cards: list[str] = []
    for row, rev_matched in rows:
        did = int(row["id"])
        rev = int(row.get("revision") or 1)
        status = str(row["status"])
        # Blocker #10/#2: if revision changed, DO NOT leak newer project/summary or mint buttons!
        if not rev_matched:
            cards.append(
                f'<div style="background:#1e293b;border:1px solid #b45309;border-radius:12px;padding:14px;margin-bottom:10px;">'
                f'<div style="font-size:12px;color:#f59e0b;">#{did} · 旧批次条目已失效</div>'
                f'<div style="color:#94a3b8;margin-top:4px;">内容或版本已变更，请查看最新通知或 Mac 看板。</div></div>'
            )
            continue
        actionable = status in ("pending", "awaiting_second_confirm")
        if actionable:
            vtok = sign_action_token(secret, decision_id=did, revision=rev, action="view", expected_status=status)
            link_html = f'<a href="/v1/action/view?token={vtok}" style="color:#38bdf8;font-weight:600;text-decoration:none;">核对并审批 →</a>'
        else:
            link_html = f'<span style="color:#94a3b8;">当前状态：{html.escape(status)}</span>'
        cards.append(
            f'<div style="background:#1e293b;border:1px solid #334155;border-radius:12px;padding:14px;margin-bottom:10px;">'
            f'<div style="font-size:12px;color:#94a3b8;">#{did} · r{rev} · {html.escape(str(row["project"]))} · {html.escape(str(row["action_type"]))}</div>'
            f'<div style="font-weight:600;margin:4px 0;">{html.escape(str(row["summary"]))}</div>'
            f'<div>{link_html}</div></div>'
        )
    return (
        '<!doctype html><html lang="zh-CN"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">'
        '<title>RayNeo Hub 待拍板批次</title></head>'
        '<body style="font-family:-apple-system,sans-serif;background:#0f172a;color:#e2e8f0;padding:16px;max-width:520px;margin:0 auto;">'
        '<h3>待拍板批次</h3>' + ("".join(cards) or "<p>暂无条目</p>") + "</body></html>"
    )


def _extract_last_user_message(messages: Any) -> str:
    if not isinstance(messages, list):
        return ""
    for msg in reversed(messages):
        if not isinstance(msg, dict) or str(msg.get("role") or "").lower() != "user":
            continue
        content = msg.get("content")
        if isinstance(content, str):
            return content.strip()
        if isinstance(content, list):
            parts: list[str] = []
            for part in content:
                if isinstance(part, dict) and part.get("type") == "text" and isinstance(part.get("text"), str):
                    parts.append(part["text"])
            if parts:
                return "".join(parts).strip()
    return ""


def _build_chat_completion_json(text: str, model: str = "rayneo-hub") -> dict[str, Any]:
    now_ts = int(time.time())
    return {
        "id": f"chatcmpl-rayneo-{secrets.token_hex(6)}",
        "object": "chat.completion",
        "created": now_ts,
        "model": model,
        "choices": [
            {
                "index": 0,
                "message": {"role": "assistant", "content": text},
                "finish_reason": "stop",
            }
        ],
    }


def _build_chat_completion_sse(text: str, model: str = "rayneo-hub") -> bytes:
    now_ts = int(time.time())
    cid = f"chatcmpl-rayneo-{secrets.token_hex(6)}"
    chunk1 = {
        "id": cid,
        "object": "chat.completion.chunk",
        "created": now_ts,
        "model": model,
        "choices": [{"index": 0, "delta": {"role": "assistant", "content": text}, "finish_reason": None}],
    }
    chunk2 = {
        "id": cid,
        "object": "chat.completion.chunk",
        "created": now_ts,
        "model": model,
        "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}],
    }
    return (
        f"data: {json.dumps(chunk1, ensure_ascii=False)}\n\n"
        f"data: {json.dumps(chunk2, ensure_ascii=False)}\n\n"
        "data: [DONE]\n\n"
    ).encode("utf-8")


def _proxy_upstream_chat_completions(
    req_body: dict[str, Any],
    *,
    env_file: Path,
    handler: http.server.BaseHTTPRequestHandler,
) -> None:
    """Transparently forward non-Hub general Q&A to configured upstream LLM (preserving SSE streaming)."""
    llm_base, llm_model, llm_key = _resolve_llm_config(env_file)
    if not llm_base:
        fallback = "当前未配置上游通用大模型，仅支持 RayNeo Hub 语音指令（如发微信、确认、下一条、派给 T3）。"
        if req_body.get("stream"):
            raw = _build_chat_completion_sse(fallback)
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream; charset=utf-8")
            handler.send_header("Content-Length", str(len(raw)))
            handler.send_header("Cache-Control", "no-store")
            handler.end_headers()
            handler.wfile.write(raw)
        else:
            raw = json.dumps(_build_chat_completion_json(fallback), ensure_ascii=False).encode("utf-8")
            handler.send_response(200)
            handler.send_header("Content-Type", "application/json; charset=utf-8")
            handler.send_header("Content-Length", str(len(raw)))
            handler.send_header("Cache-Control", "no-store")
            handler.end_headers()
            handler.wfile.write(raw)
        return

    base = llm_base.rstrip("/")
    endpoint = base if base.endswith("/chat/completions") else f"{base}/chat/completions"
    fwd = dict(req_body)
    req_model = str(fwd.get("model") or "").strip()
    if not req_model or req_model.lower() in {"rayneo-hub", "rayneo", "hub", "auto", "default"}:
        fwd["model"] = llm_model or "qwen-flash"
    headers = {"Content-Type": "application/json; charset=utf-8"}
    if llm_key:
        headers["Authorization"] = f"Bearer {llm_key}"
    if fwd.get("stream"):
        headers["Accept"] = "text/event-stream"

    import urllib.error
    import urllib.request

    upstream_req = urllib.request.Request(
        endpoint,
        data=json.dumps(fwd, ensure_ascii=False).encode("utf-8"),
        headers=headers,
        method="POST",
    )
    try:
        with open_llm_url(upstream_req, timeout=45.0) as resp:
            ctype = resp.headers.get("Content-Type") or (
                "text/event-stream; charset=utf-8" if fwd.get("stream") else "application/json; charset=utf-8"
            )
            if fwd.get("stream") and "text/event-stream" in ctype.lower():
                handler.send_response(resp.status)
                handler.send_header("Content-Type", ctype)
                handler.send_header("Cache-Control", "no-store")
                handler.send_header("Connection", "close")
                handler.end_headers()
                while True:
                    line = resp.readline()
                    if not line:
                        break
                    handler.wfile.write(line)
                    handler.wfile.flush()
            else:
                raw = resp.read()
                handler.send_response(resp.status)
                handler.send_header("Content-Type", ctype)
                handler.send_header("Content-Length", str(len(raw)))
                handler.send_header("Cache-Control", "no-store")
                handler.end_headers()
                handler.wfile.write(raw)
    except Exception as exc:
        err_msg = f"上游模型暂不可用：{type(exc).__name__}"
        if req_body.get("stream"):
            raw = _build_chat_completion_sse(err_msg)
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream; charset=utf-8")
            handler.send_header("Content-Length", str(len(raw)))
            handler.send_header("Cache-Control", "no-store")
            handler.end_headers()
            handler.wfile.write(raw)
        else:
            raw = json.dumps(_build_chat_completion_json(err_msg), ensure_ascii=False).encode("utf-8")
            handler.send_response(200)
            handler.send_header("Content-Type", "application/json; charset=utf-8")
            handler.send_header("Content-Length", str(len(raw)))
            handler.send_header("Cache-Control", "no-store")
            handler.end_headers()
            handler.wfile.write(raw)


def create_hub_server(
    *,
    host: str = "127.0.0.1",
    port: int = 8778,
    db_path: Path = DEFAULT_DB,
    outbox_path: Path = DEFAULT_OUTBOX,
    env_file: Path = DEFAULT_ENV_FILE,
    api_token: str | None = None,
    enable_t3: bool = True,
    poki_device: str | None = None,
    notifier_factory: Any = None,
    poki_sender: Any = None,
    poki_caller_factory: Any = None,
    t3_dispatcher: Any = None,
    enqueue_execution: Any = None,
    target_resolver: Any = None,
    intent_resolver: Any = None,
    upstream_chat_proxy: Any = None,
    grok_callback_secret: str | None = None,
    grok_webhook_key: str | None = None,
    grok_unauth_rate_limit_per_min: int = DEFAULT_UNAUTH_RATE_LIMIT_PER_MIN,
    grok_rate_limit_per_min: int = DEFAULT_AUTH_RATE_LIMIT_PER_MIN,
    grok_read_timeout_s: float = DEFAULT_READ_TIMEOUT_S,
    grok_max_concurrent_reads: int = 16,
    max_workers: int = 32,
    header_timeout_s: float = 5.0,
) -> http.server.ThreadingHTTPServer:
    secret = api_token if api_token is not None else ensure_hub_api_token(env_file)
    grok_secret = (
        grok_callback_secret
        if grok_callback_secret is not None
        else get_config("GROK_CALLBACK_SECRET", "", env_file).strip()
    )
    _, env_wh_key = resolve_grok_webhook_config(env_file)
    resolved_grok_wh_key = grok_webhook_key if grok_webhook_key is not None else env_wh_key
    grok_unauth_limiter = SlidingWindowRateLimiter(max_requests=grok_unauth_rate_limit_per_min, window_s=60.0)
    grok_auth_limiter = SlidingWindowRateLimiter(max_requests=grok_rate_limit_per_min, window_s=60.0)
    grok_body_sem = threading.BoundedSemaphore(max(1, int(grok_max_concurrent_reads)))
    from approval_hub import resolve_wechat_sender_device
    resolved_poki = poki_device if poki_device is not None else (resolve_wechat_sender_device(None, env_file) or "")

    def make_notifier() -> Any:
        if notifier_factory is not None:
            return notifier_factory()
        return HubNotifier(env_file=env_file)

    class Handler(HeaderDeadlineHTTPRequestHandler):
        def log_message(self, *args: Any) -> None:
            pass

        def _send_json(self, code: int, payload: dict[str, Any]) -> None:
            raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(raw)

        def _send_html(self, code: int, body: str) -> None:
            raw = body.encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(raw)

        def _check_bearer(self) -> bool:
            auth = (self.headers.get("Authorization") or "").strip()
            if not auth.startswith("Bearer "):
                return False
            candidate = auth[7:].strip()
            return bool(secret) and hmac.compare_digest(candidate, secret)

        def _read_body(self, max_bytes: int = 131072) -> bytes:
            length = int(self.headers.get("Content-Length") or "0")
            if length < 0 or length > max_bytes:
                raise ValueError("payload_too_large")
            return self.rfile.read(length) if length > 0 else b""

        def do_GET(self) -> None:
            parsed = urllib.parse.urlsplit(self.path)
            qs = urllib.parse.parse_qs(parsed.query)
            if parsed.path == "/health":
                return self._send_json(200, {"ok": True, "service": "rayneo-hub-server"})

            if parsed.path in ("/favicon.png", "/favicon.ico"):
                icon_path = Path(__file__).resolve().parent / "favicon.png"
                if icon_path.is_file():
                    raw_icon = icon_path.read_bytes()
                    self.send_response(200)
                    self.send_header("Content-Type", "image/png")
                    self.send_header("Content-Length", str(len(raw_icon)))
                    self.send_header("Cache-Control", "public, max-age=86400")
                    self.end_headers()
                    self.wfile.write(raw_icon)
                    return
                return self._send_json(404, {"error": "not_found"})

            if parsed.path == "/v1/models":
                if not self._check_bearer():
                    return self._send_json(401, {"error": "unauthorized"})
                _, up_model, _ = _resolve_llm_config(env_file)
                models = [{"id": "rayneo-hub", "object": "model"}]
                if up_model and up_model != "rayneo-hub":
                    models.append({"id": up_model, "object": "model"})
                return self._send_json(200, {"object": "list", "data": models})

            if parsed.path == "/v1/snapshot":
                if not self._check_bearer():
                    return self._send_json(401, {"error": "unauthorized"})
                store = HubStore(db_path)
                try:
                    return self._send_json(200, build_board_snapshot(store, env_file))
                finally:
                    store.close()

            if parsed.path == "/v1/action/view":
                tok = (qs.get("token") or [""])[0]
                claims = verify_action_token(secret, tok, expected_action="view")
                if not claims:
                    return self._send_html(401, _render_stale_html("链接失效", "令牌已过期或签名无效。"))
                store = HubStore(db_path)
                try:
                    row = store.get_decision(claims["decision_id"])
                    if not row:
                        return self._send_html(404, _render_stale_html("未找到待办", "目标事项不存在。"))
                    # Blocker #2: strictly verify token revision & stage — NEVER mint fresh action buttons for stale links!
                    if int(row.get("revision") or 1) != int(claims["revision"]):
                        return self._send_html(409, _render_stale_html("内容已更新（409）", "该条草稿或项目已被修改，旧链接已作废，请查看新通知或 Mac 看板。"))
                    if (
                        claims["expected_status"]
                        and str(row["status"]) in ("pending", "awaiting_second_confirm")
                        and str(row["status"]) != claims["expected_status"]
                    ):
                        return self._send_html(409, _render_stale_html("审批阶段已变化（409）", "该条目已进入下一审批阶段，请使用最新通知中的按钮。"))
                    return self._send_html(200, _render_mobile_view(row, secret))
                finally:
                    store.close()

            if parsed.path == "/v1/action/batch":
                tok = (qs.get("token") or [""])[0]
                pairs = verify_batch_token(secret, tok)
                if not pairs:
                    return self._send_html(401, _render_stale_html("批次链接失效", "令牌已过期或签名无效。"))
                store = HubStore(db_path)
                try:
                    rows: list[tuple[dict[str, Any], bool]] = []
                    for did, expected_rev in pairs:
                        r = store.get_decision(did)
                        if r:
                            rows.append((r, int(r.get("revision") or 1) == expected_rev))
                    return self._send_html(200, _render_batch_view(rows, secret))
                finally:
                    store.close()

            return self._send_json(404, {"error": "not_found"})

        def do_POST(self) -> None:
            parsed = urllib.parse.urlsplit(self.path)
            qs = urllib.parse.parse_qs(parsed.query)
            want_html = (qs.get("html") or [""])[0] == "1"

            if parsed.path == "/v1/chat/completions":
                if not self._check_bearer():
                    return self._send_json(401, {"error": "unauthorized"})
                try:
                    raw_bytes = self._read_body(max_bytes=524288)
                except ValueError:
                    return self._send_json(413, {"error": "payload_too_large"})
                try:
                    req_obj = json.loads(raw_bytes.decode("utf-8"))
                except json.JSONDecodeError:
                    return self._send_json(400, {"error": "invalid_json"})
                if not isinstance(req_obj, dict):
                    return self._send_json(400, {"error": "invalid_json"})
                want_stream = bool(req_obj.get("stream"))
                req_model = str(req_obj.get("model") or "rayneo-hub").strip() or "rayneo-hub"
                user_text = _extract_last_user_message(req_obj.get("messages"))

                # Fast connectivity probe from LovelyRayNeoio OpenAiApiClient.testConnection()
                if user_text.lower() == "ping" and not want_stream:
                    return self._send_json(200, _build_chat_completion_json("OK", model=req_model))

                store = HubStore(db_path)
                try:
                    voice_kw: dict[str, Any] = {
                        "outbox_path": outbox_path,
                        "poki_device": resolved_poki or None,
                        "enable_t3": enable_t3,
                        "env_file": env_file,
                        "enqueue_execution": enqueue_execution,
                    }
                    if poki_sender is not None:
                        voice_kw["poki_sender"] = poki_sender
                    if poki_caller_factory is not None:
                        voice_kw["poki_caller_factory"] = poki_caller_factory
                    if t3_dispatcher is not None:
                        voice_kw["t3_dispatcher"] = t3_dispatcher
                    if target_resolver is not None:
                        voice_kw["target_resolver"] = target_resolver
                    if intent_resolver is not None:
                        voice_kw["intent_resolver"] = intent_resolver
                    voice_res = handle_external_voice_command(store, make_notifier(), user_text, **voice_kw)
                finally:
                    store.close()

                if voice_res.get("handled"):
                    reply_text = str(voice_res.get("reply") or "已处理。")
                    if want_stream:
                        raw = _build_chat_completion_sse(reply_text, model=req_model)
                        self.send_response(200)
                        self.send_header("Content-Type", "text/event-stream; charset=utf-8")
                        self.send_header("Content-Length", str(len(raw)))
                        self.send_header("Cache-Control", "no-store")
                        self.end_headers()
                        self.wfile.write(raw)
                        return
                    return self._send_json(200, _build_chat_completion_json(reply_text, model=req_model))

                if upstream_chat_proxy is not None:
                    proxy_out = upstream_chat_proxy(req_obj)
                    if isinstance(proxy_out, str):
                        if want_stream:
                            raw = _build_chat_completion_sse(proxy_out, model=req_model)
                            self.send_response(200)
                            self.send_header("Content-Type", "text/event-stream; charset=utf-8")
                            self.send_header("Content-Length", str(len(raw)))
                            self.send_header("Cache-Control", "no-store")
                            self.end_headers()
                            self.wfile.write(raw)
                            return
                        return self._send_json(200, _build_chat_completion_json(proxy_out, model=req_model))
                    return self._send_json(200, proxy_out)

                _proxy_upstream_chat_completions(req_obj, env_file=env_file, handler=self)
                return

            if parsed.path == "/v1/ingest":
                if not self._check_bearer():
                    return self._send_json(401, {"error": "unauthorized"})
                try:
                    raw_bytes = self._read_body()
                except ValueError:
                    return self._send_json(413, {"error": "payload_too_large"})
                ctype = (self.headers.get("Content-Type") or "").lower()
                text = ""
                title = "全天智记"
                source = "lifelog_share"
                source_ref: dict[str, Any] = {}
                if "application/json" in ctype:
                    try:
                        obj = json.loads(raw_bytes.decode("utf-8"))
                        text = str(obj.get("text") or obj.get("content") or "").strip()
                        title = str(obj.get("title") or title).strip()[:60]
                        source = str(obj.get("source") or source).strip()[:32]
                        if isinstance(obj.get("source_ref"), dict):
                            source_ref = obj["source_ref"]
                    except json.JSONDecodeError:
                        return self._send_json(400, {"error": "invalid_json"})
                else:
                    text = raw_bytes.decode("utf-8", errors="replace").strip()
                if not text:
                    return self._send_json(400, {"error": "empty_text"})
                store = HubStore(db_path)
                try:
                    res = ingest_lifelog_text(
                        store,
                        text,
                        title=title,
                        source=source,
                        source_ref=source_ref,
                        env_file=env_file,
                        notifier=make_notifier(),
                    )
                    return self._send_json(200, {"ok": True, **res})
                finally:
                    store.close()

            if parsed.path == "/v1/action/set-project":
                tok = (qs.get("token") or [""])[0]
                claims = verify_action_token(secret, tok, expected_action="set_project")
                if not claims:
                    return self._send_html(401, _render_stale_html("链接失效", "项目修改令牌无效或已过期。"))
                try:
                    raw_bytes = self._read_body()
                except ValueError:
                    return self._send_html(413, _render_stale_html("请求体过大（413）", "提交内容超过大小限制。"))
                form = urllib.parse.parse_qs(raw_bytes.decode("utf-8", errors="replace"))
                project = (form.get("project") or [""])[0].strip()
                store = HubStore(db_path)
                try:
                    res = action_update_project(
                        store,
                        claims["decision_id"],
                        project,
                        expected_revision=claims["revision"],
                        expected_status=claims["expected_status"] or None,
                    )
                    if not res.get("ok"):
                        return self._send_html(409, _render_stale_html("项目修改被拒绝（409）", f"原因：{res.get('error', 'stale_revision')}"))
                    # Render strictly from the exact TX-returned row snapshot (never re-read a newer concurrent edit!)
                    tx_row = res.get("row")
                    if not isinstance(tx_row, dict):
                        return self._send_html(409, _render_stale_html("项目修改异常（409）", "未能取得已提交版本快照。"))
                    return self._send_html(200, _render_mobile_view(tx_row, secret, message=f"已切换项目为 {project}（版本 r{tx_row['revision']}）"))
                finally:
                    store.close()

            if parsed.path in {"/v1/action/confirm", "/v1/action/cancel"}:
                action_name = "confirm" if parsed.path.endswith("/confirm") else "cancel"
                tok = (qs.get("token") or [""])[0]
                claims = verify_action_token(secret, tok, expected_action=action_name)
                if not claims:
                    return self._send_json(401, {"error": "invalid_or_expired_token"})
                store = HubStore(db_path)
                try:
                    notifier = make_notifier()
                    if action_name == "confirm":
                        confirm_kw: dict[str, Any] = {
                            "decision_id": claims["decision_id"],
                            "expected_revision": claims["revision"],
                            "expected_status": claims["expected_status"] or None,
                            "poki_device": resolved_poki or None,
                            "enable_t3": enable_t3,
                            "channel": "mobile_http",
                            "env_file": env_file,
                        }
                        if poki_sender is not None:
                            confirm_kw["poki_sender"] = poki_sender
                        if poki_caller_factory is not None:
                            confirm_kw["poki_caller_factory"] = poki_caller_factory
                        if t3_dispatcher is not None:
                            confirm_kw["t3_dispatcher"] = t3_dispatcher
                        if enqueue_execution is not None:
                            confirm_kw["enqueue_execution"] = enqueue_execution
                        res = action_confirm(store, notifier, outbox_path, **confirm_kw)
                    else:
                        res = action_cancel(
                            store,
                            notifier,
                            decision_id=claims["decision_id"],
                            expected_revision=claims["revision"],
                            expected_status=claims["expected_status"] or None,
                            channel="mobile_http",
                        )
                    conflict_states = {"stale_revision", "stale_state", "conflict_retry", "not_actionable"}
                    is_conflict = res.get("status") in conflict_states
                    http_code = 409 if is_conflict else 200
                    if want_html:
                        if is_conflict:
                            return self._send_html(409, _render_stale_html("操作未执行（409）", f"状态冲突：{res.get('status')}，未签发新按钮，请刷新最新通知。"))
                        # Blocker #2: render strictly from exact TX snapshot matching claimed revision (never re-read newer concurrent edit!)
                        tx_row = res.get("row")
                        if not isinstance(tx_row, dict) or int(tx_row.get("revision") or 0) != int(claims["revision"]):
                            return self._send_html(409, _render_stale_html("版本已变化（409）", "处理期间任务版本已更新，未签发新按钮，请查看最新通知或 Mac 看板。"))
                        dispatch_status = (res.get("record") or {}).get("dispatch", {}).get("status")
                        if dispatch_status == "queued_async":
                            msg = "已确认并加入后台执行队列，完成后将自动推送回执。"
                        else:
                            msg = f"已处理：{res.get('status') or dispatch_status or 'ok'}"
                        return self._send_html(200, _render_mobile_view(tx_row, secret, message=msg))
                    return self._send_json(http_code, res)
                finally:
                    store.close()

            if parsed.path == "/v1/grok/decision":
                code, res = read_and_handle_grok_http_post(
                    self,
                    db_path=db_path,
                    secret=grok_secret,
                    hub_token=secret,
                    webhook_key=resolved_grok_wh_key,
                    unauth_limiter=grok_unauth_limiter,
                    auth_limiter=grok_auth_limiter,
                    read_timeout_s=grok_read_timeout_s,
                    body_read_sem=grok_body_sem,
                )
                return self._send_json(code, res)

            return self._send_json(404, {"error": "not_found"})

    return BoundedThreadingHTTPServer(
        (host, int(port)),
        Handler,
        max_workers=max_workers,
        header_timeout_s=header_timeout_s,
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="RayNeoHub Authenticated HTTP Server (Mobile/Tailscale/LAN)")
    parser.add_argument("--host", default="")
    parser.add_argument("--port", type=int, default=0)
    parser.add_argument("--db", type=Path, default=DEFAULT_DB)
    parser.add_argument("--outbox", type=Path, default=DEFAULT_OUTBOX)
    parser.add_argument("--env-file", type=Path, default=DEFAULT_ENV_FILE)
    parser.add_argument("--enable-t3", action="store_true")
    parser.add_argument("--poki-device", default="")
    args = parser.parse_args(argv)

    host = args.host.strip() or get_config("HUB_BIND_HOST", "127.0.0.1", args.env_file)
    port = args.port or int(get_config("HUB_BIND_PORT", "8778", args.env_file) or "8778")
    ensure_hub_api_token(args.env_file)
    enable_t3 = args.enable_t3 or (get_config("HUB_ENABLE_T3", "", args.env_file) == "1")
    from approval_hub import resolve_wechat_sender_device
    poki_dev = resolve_wechat_sender_device(args.poki_device, args.env_file) or ""

    srv = create_hub_server(
        host=host,
        port=port,
        db_path=args.db,
        outbox_path=args.outbox,
        env_file=args.env_file,
        enable_t3=enable_t3,
        poki_device=poki_dev,
        # Scheme-A async execution: enqueue into hub.db (picked up in <=0.3s by rayneo-watcher's rayneo-executor)
        enqueue_execution=lambda _jid: None,
    )
    print(json.dumps({"listening": f"http://{host}:{port}", "enable_t3": enable_t3}, ensure_ascii=False), flush=True)
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        srv.server_close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
