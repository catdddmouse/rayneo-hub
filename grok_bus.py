"""Hardened RayNeoHub <-> Grok Bot Real-Time Fast-Bus (MVP).

Security & concurrency invariants (closed across Claude Opus 5.5 + Codex gpt-6.2-sol reviews):
  - P0-1 Credential Isolation: `POST /v1/grok/decision` accepts ONLY HMAC-SHA256 signed with
    dedicated `GROK_CALLBACK_SECRET` (isolated from BOTH `HUB_API_TOKEN` & `GROK_WEBHOOK_KEY`).
    Signature covers canonical `"{ts}.{nonce}.{event_id}.{body_sha256}"` (64-hex ASCII).
  - P0-2 No Public Relay Plaintext: Never routes Grok return payloads or signed action URLs
    through public `ntfy.sh`.
  - P0-3 Enum-Only Untrusted Output & Complete HUD Preview: Grok ONLY returns `SILENT_ARCHIVE`
    or `QUEUE_DRAFT` in MVP; `draft_reply` capped at <= 160 chars so 100% fits glasses HUD
    preview; `target_chat` strictly pinned from local `grok_dispatches`; `action_type` fixed to
    `wechat_reply` with forced `risk='high'` & mandatory two-step human confirmation.
  - P1-2/P1-3/P1-4 Persistent Debounce, Lease Recovery & Atomic Fallback:
    Debounced bursts & snapshot fingerprints persist in SQLite; `claim_due_grok_events` supersedes
    older `sending`/`sent` per chat and sets `lease_until` + `expires_at`; fast callbacks arriving
    while `sending` succeed; expired callbacks are rejected even pre-sweep; timed-out `sent` and
    crashed `sending` leases atomically transition to `fallback` + local L1 DecisionItem in one TX.
  - P1-5 Strict Egress Privacy: Fail-closed `GROK_EGRESS_CHATS` re-verified right before POST;
    salted opaque `chat_alias()`; raw text redacted BEFORE truncation (strips sender names,
    full URLs including hostnames, emails, phones, keys incl. `gcb_`); callback response NEVER
    echoes local `target_chat`.
  - P1-6/P1-7 Hardened HTTP Boundary: Shared body reader rejects `Transfer-Encoding`, duplicate
    `Content-Length`, short reads, and `>64KB` pre-read with socket timeout; separate unauth vs
    authenticated sliding-window rate limits; ±5m timestamp window; nonce consumed only on valid
    accepted state transitions (never burned on 404/409).
  - P2-2 HTTPS-Only Non-Redirecting Outbound Webhook: Prevents `GROK_WEBHOOK_KEY` header leakage.
"""
from __future__ import annotations

import argparse
from collections import deque
import fcntl
import hashlib
import hmac
import http.server
import json
import os
from pathlib import Path
import re
import secrets
import socket
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Callable

from hub_config import guess_project_id
from hub_logging import log_event
from hub_store import DEFAULT_DB, HubStore
from openrayneo_client import DEFAULT_ENV_FILE, get_config
from triage_engine import DEFAULT_SWATO_LATEST
from vip_radar import _ACK_ONLY_RE, chat_alias, load_vip_radar_config, redact_local

GROK_BUS_PROTOCOL = "rayneohub.grok.v1"
MAX_CALLBACK_BODY_BYTES = 65536
MAX_GROK_DRAFT_REPLY_CHARS = 160
MAX_TIMESTAMP_SKEW_S = 300
DEFAULT_NONCE_TTL_S = 600
DEFAULT_DEBOUNCE_S = 60
DEFAULT_MAX_WAIT_S = 120
DEFAULT_TIMEOUT_FALLBACK_S = 180
DEFAULT_SENDING_LEASE_S = 30
DEFAULT_UNAUTH_RATE_LIMIT_PER_MIN = 120
DEFAULT_AUTH_RATE_LIMIT_PER_MIN = 30
DEFAULT_READ_TIMEOUT_S = 2.0

MVP_ALLOWED_TRACKS = frozenset({"SILENT_ARCHIVE", "QUEUE_DRAFT"})
_NONCE_RE = re.compile(r"^[A-Za-z0-9._-]{8,128}$")
_EVENT_ID_RE = re.compile(r"^evt_[a-f0-9]{8,32}$")
_SIG_RE = re.compile(r"^sha256=[0-9a-f]{64}$")

_EGRESS_URL_RE = re.compile(r"https?://\S+", re.IGNORECASE)
_EGRESS_EMAIL_RE = re.compile(r"(?<![A-Za-z0-9._%+-])[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
_EGRESS_BARE_DOMAIN_RE = re.compile(
    r"(?<![A-Za-z0-9_@.-])(?:[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?\.)+[A-Za-z]{2,15}(?::\d{2,5})?(?:/[^\s，。；,;!?！？\u4e00-\u9fff]*)?",
    re.IGNORECASE,
)
_EGRESS_SECRET_RE = re.compile(
    r"(?i)(?:(?<![A-Za-z0-9_])(?:sk-[A-Za-z0-9_-]{10,}|avs_[A-Za-z0-9_-]{8,}|gcb_[A-Za-z0-9_-]{10,}|gas_[A-Za-z0-9_-]{10,}"
    r"|gh[pousr]_[A-Za-z0-9]{16,})|Bearer\s+[A-Za-z0-9_./+-]{10,}"
    r"|(?<![A-Za-z0-9_])(?:api[_-]?key|token|secret|password|passwd)\s*[:=]\s*[A-Za-z0-9_./+-]{6,})"
)


class _DeadlineRFile:
    """Thin wrapper around socket rfile enforcing an overall wall-clock deadline during request-line & header parsing."""

    def __init__(self, raw_rfile: Any, conn: socket.socket, deadline: float | None) -> None:
        self._raw = raw_rfile
        self._conn = conn
        self._deadline = deadline

    def clear_deadline(self, restore_timeout: float | None = None) -> None:
        self._deadline = None
        try:
            self._conn.settimeout(restore_timeout)
        except OSError:
            pass

    def _apply_deadline(self) -> None:
        if self._deadline is None:
            return
        left = self._deadline - time.monotonic()
        if left <= 0:
            raise TimeoutError("header_read_timeout")
        self._conn.settimeout(max(0.05, left))

    def readline(self, size: int = -1) -> bytes:
        buf = bytearray()
        while True:
            if size is not None and size >= 0:
                rem = size - len(buf)
                if rem <= 0:
                    break
            else:
                rem = 4096
            pre = getattr(self, "_prefetch", b"")
            if pre:
                nl = pre.find(b"\n")
                if nl != -1 and (size is None or size < 0 or nl + 1 <= rem):
                    buf.extend(pre[: nl + 1])
                    self._prefetch = pre[nl + 1 :]
                    break
                take = pre[:rem] if (size is not None and size >= 0) else pre
                buf.extend(take)
                self._prefetch = pre[len(take) :]
                if b"\n" in take:
                    break
                continue
            if self._deadline is None:
                tail = self._raw.readline(rem if (size is not None and size >= 0) else -1)
                buf.extend(tail)
                break
            self._apply_deadline()
            chunk = self._raw.read1(min(rem, 4096)) if hasattr(self._raw, "read1") else self._raw.read(1)
            if not chunk:
                break
            nl = chunk.find(b"\n")
            if nl != -1:
                buf.extend(chunk[: nl + 1])
                extra = chunk[nl + 1 :]
                if extra:
                    self._prefetch = extra
                break
            buf.extend(chunk)
        return bytes(buf)

    def _consume_prefetch(self, size: int | None) -> bytes:
        pre = getattr(self, "_prefetch", b"")
        if not pre:
            return b""
        if size is None or size < 0 or size >= len(pre):
            self._prefetch = b""
            return pre
        self._prefetch = pre[size:]
        return pre[:size]

    def read1(self, size: int = -1) -> bytes:
        pre = self._consume_prefetch(size)
        if pre:
            return pre
        self._apply_deadline()
        return self._raw.read1(size) if hasattr(self._raw, "read1") else self._raw.read(size)

    def read(self, size: int = -1) -> bytes:
        pre = self._consume_prefetch(size)
        if size is not None and size >= 0:
            rem = size - len(pre)
            if rem <= 0:
                return pre
            self._apply_deadline()
            return pre + self._raw.read(rem)
        self._apply_deadline()
        return pre + self._raw.read()

    def __getattr__(self, name: str) -> Any:
        return getattr(self._raw, name)


class HeaderDeadlineHTTPRequestHandler(http.server.BaseHTTPRequestHandler):
    """BaseHTTPRequestHandler that enforces an overall wall-clock timeout while reading request line & headers."""

    header_timeout_s: float = 5.0

    def setup(self) -> None:
        super().setup()
        t = getattr(self.server, "header_timeout_s", self.header_timeout_s)
        self._hdr_rfile = _DeadlineRFile(self.rfile, self.connection, time.monotonic() + max(0.2, float(t)))
        self.rfile = self._hdr_rfile  # type: ignore[assignment]

    def parse_request(self) -> bool:
        ok = super().parse_request()
        if ok and hasattr(self, "_hdr_rfile"):
            self._hdr_rfile.clear_deadline(restore_timeout=None)
        return ok


class BoundedThreadingHTTPServer(http.server.ThreadingHTTPServer):
    """ThreadingHTTPServer with bounded worker concurrency and request-header timeout protection."""

    daemon_threads = True
    allow_reuse_address = True
    request_queue_size = 64

    def __init__(
        self,
        server_address: tuple[str, int],
        RequestHandlerClass: type[http.server.BaseHTTPRequestHandler],
        *,
        max_workers: int = 32,
        header_timeout_s: float = 5.0,
    ) -> None:
        self._worker_sem = threading.BoundedSemaphore(max(2, int(max_workers)))
        self.header_timeout_s = max(0.2, float(header_timeout_s))
        super().__init__(server_address, RequestHandlerClass)

    def process_request(self, request: Any, client_address: Any) -> None:
        if not self._worker_sem.acquire(blocking=False):
            busy = b'{"ok":false,"error":"server_busy"}'
            try:
                request.sendall(
                    b"HTTP/1.1 503 Service Unavailable\r\n"
                    b"Content-Type: application/json; charset=utf-8\r\n"
                    + f"Content-Length: {len(busy)}\r\n".encode("ascii")
                    + b"Connection: close\r\n\r\n"
                    + busy
                )
            except OSError:
                pass
            self.shutdown_request(request)
            return
        try:
            super().process_request(request, client_address)
        except Exception:
            self._worker_sem.release()
            raise

    def process_request_thread(self, request: Any, client_address: Any) -> None:
        try:
            try:
                request.settimeout(self.header_timeout_s)
            except OSError:
                pass
            super().process_request_thread(request, client_address)
        finally:
            self._worker_sem.release()


class SlidingWindowRateLimiter:
    """Thread-safe sliding-window rate limiter."""

    def __init__(self, max_requests: int = DEFAULT_AUTH_RATE_LIMIT_PER_MIN, window_s: float = 60.0) -> None:
        self.max_requests = max(1, int(max_requests))
        self.window_s = max(1.0, float(window_s))
        self._lock = threading.Lock()
        self._hits: deque[float] = deque()

    def allow(self, now_mono: float | None = None) -> bool:
        now = time.monotonic() if now_mono is None else float(now_mono)
        cutoff = now - self.window_s
        with self._lock:
            while self._hits and self._hits[0] <= cutoff:
                self._hits.popleft()
            if len(self._hits) >= self.max_requests:
                return False
            self._hits.append(now)
            return True


def redact_for_grok_egress(
    raw_text: str,
    *,
    max_len: int = 80,
    known_names: list[str] | None = None,
) -> str:
    """Strictly redact FULL untruncated text FIRST (known sender/chat names, secrets, URLs, emails, bare domains, phones/cards/OTPs), THEN clip."""
    s = str(raw_text or "").replace("\x00", "").strip()
    if not s:
        return ""
    if known_names:
        uniq = sorted({str(n or "").strip() for n in known_names if str(n or "").strip()}, key=len, reverse=True)
        for name in uniq:
            if len(name) == 1:
                if name.isascii():
                    if name.isalnum():
                        s = re.sub(rf"(?<![A-Za-z0-9_]){re.escape(name)}(?![A-Za-z0-9_])", "[联系人]", s)
                else:
                    s = s.replace(name, "[联系人]")
            elif name.isascii():
                s = re.sub(re.escape(name), "[联系人]", s, flags=re.IGNORECASE)
            else:
                s = s.replace(name, "[联系人]")
    s = _EGRESS_SECRET_RE.sub("[密钥]", s)
    s = _EGRESS_URL_RE.sub("[链接]", s)
    s = _EGRESS_EMAIL_RE.sub("[邮箱]", s)
    s = _EGRESS_BARE_DOMAIN_RE.sub("[链接]", s)
    # Apply redact_local with generous length so nothing is clipped before pattern matching, then clip cleanly
    s = redact_local(s, max_len=max(len(s) + 16, 4096))
    if len(s) > max_len:
        s = s[: max(10, max_len - 1)].rstrip(" ，,；;:") + "…"
    return s


def _load_dotenv_file(path: Path) -> dict[str, str]:
    out: dict[str, str] = {}
    if not path.is_file():
        return out
    try:
        for line in path.read_text(encoding="utf-8").splitlines():
            s = line.strip()
            if not s or s.startswith("#") or "=" not in s:
                continue
            if s.startswith("export "):
                s = s[7:].strip()
            k, v = s.split("=", 1)
            out[k.strip()] = v.strip().strip('"').strip("'")
    except OSError:
        return {}
    return out


def ensure_grok_callback_secret(env_file: Path = DEFAULT_ENV_FILE) -> str:
    """Atomically return or generate dedicated `GROK_CALLBACK_SECRET` (0600, separate from HUB_API_TOKEN & GROK_WEBHOOK_KEY)."""
    existing = get_config("GROK_CALLBACK_SECRET", "", env_file).strip()
    if existing:
        return existing
    env_file.parent.mkdir(parents=True, exist_ok=True)
    lock_path = env_file.parent / f".{env_file.name}.lock"
    with lock_path.open("a+", encoding="utf-8") as lock_fh:
        fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX)
        try:
            existing = get_config("GROK_CALLBACK_SECRET", "", env_file).strip()
            if existing:
                return existing
            token = "gcb_" + secrets.token_urlsafe(32)
            fd = os.open(str(env_file), os.O_CREAT | os.O_RDWR, 0o600)
            os.fchmod(fd, 0o600)
            with os.fdopen(fd, "r+", encoding="utf-8") as fh:
                content = fh.read()
                prefix = "\n" if (content and not content.endswith("\n")) else ""
                fh.seek(0, os.SEEK_END)
                fh.write(f"{prefix}GROK_CALLBACK_SECRET={token}\n")
                fh.flush()
                os.fsync(fh.fileno())
            return token
        finally:
            fcntl.flock(lock_fh.fileno(), fcntl.LOCK_UN)


def resolve_grok_webhook_config(env_file: Path = DEFAULT_ENV_FILE) -> tuple[str, str]:
    """Read (GROK_WEBHOOK_URL, GROK_WEBHOOK_KEY) from env_file or configured GROK_WEBHOOK_ENV_FILE."""
    url = get_config("GROK_WEBHOOK_URL", "", env_file).strip()
    key = get_config("GROK_WEBHOOK_KEY", "", env_file).strip()
    if url and key:
        return url, key
    ext_path_raw = get_config("GROK_WEBHOOK_ENV_FILE", "", env_file).strip()
    if ext_path_raw:
        ext_vals = _load_dotenv_file(Path(ext_path_raw).expanduser())
        url = url or ext_vals.get("GROK_WEBHOOK_URL", "").strip()
        key = key or ext_vals.get("GROK_WEBHOOK_KEY", "").strip()
    return url, key


def ensure_grok_alias_salt(env_file: Path = DEFAULT_ENV_FILE) -> str:
    """Atomically return or generate a local-only `GROK_ALIAS_SALT` (0600, NEVER derived from GROK_CALLBACK_SECRET)."""
    existing = get_config("GROK_ALIAS_SALT", "", env_file).strip()
    if existing:
        return existing
    env_file.parent.mkdir(parents=True, exist_ok=True)
    lock_path = env_file.parent / f".{env_file.name}.lock"
    with lock_path.open("a+", encoding="utf-8") as lock_fh:
        fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX)
        try:
            existing = get_config("GROK_ALIAS_SALT", "", env_file).strip()
            if existing:
                return existing
            salt = "gas_" + secrets.token_urlsafe(24)
            fd = os.open(str(env_file), os.O_CREAT | os.O_RDWR, 0o600)
            os.fchmod(fd, 0o600)
            with os.fdopen(fd, "r+", encoding="utf-8") as fh:
                content = fh.read()
                prefix = "\n" if (content and not content.endswith("\n")) else ""
                fh.seek(0, os.SEEK_END)
                fh.write(f"{prefix}GROK_ALIAS_SALT={salt}\n")
                fh.flush()
                os.fsync(fh.fileno())
            return salt
        finally:
            fcntl.flock(lock_fh.fileno(), fcntl.LOCK_UN)


def resolve_alias_salt(env_file: Path = DEFAULT_ENV_FILE) -> str:
    """Resolve independent local-only secret salt for opaque `chat_alias()` (never derivable by remote callback signer)."""
    return ensure_grok_alias_salt(env_file)


def get_allowed_grok_egress_chats(env_file: Path = DEFAULT_ENV_FILE) -> tuple[bool, set[str]]:
    """Return (allow_all, exact_chat_names). Fail-closed empty set by default!"""
    raw = get_config("GROK_EGRESS_CHATS", "", env_file).strip()
    if not raw:
        return False, set()
    parts = [p.strip() for p in raw.split(",") if p.strip()]
    if "*" in parts:
        return True, set()
    return False, {p.lower() for p in parts}


def is_chat_allowed_for_grok_egress(
    target_chat: str,
    *,
    env_file: Path = DEFAULT_ENV_FILE,
    excluded_names: list[str] | None = None,
) -> bool:
    name = str(target_chat or "").strip()
    if not name:
        return False
    low = name.lower()
    for ex in excluded_names or []:
        ex_low = str(ex or "").strip().lower()
        if ex_low and (low == ex_low or ex_low in low):
            return False
    allow_all, allowed = get_allowed_grok_egress_chats(env_file)
    if allow_all:
        return True
    return low in allowed


def compute_canonical_signature(
    secret: str,
    *,
    ts: str | int,
    nonce: str,
    event_id: str,
    body_bytes: bytes,
) -> str:
    """Compute canonical HMAC-SHA256 over `ts.nonce.event_id.sha256(body)`."""
    body_hash = hashlib.sha256(body_bytes).hexdigest()
    canonical = f"{ts}.{nonce}.{event_id}.{body_hash}".encode("utf-8")
    digest = hmac.new(secret.encode("utf-8"), canonical, hashlib.sha256).hexdigest()
    return f"sha256={digest}"


def verify_grok_callback_request(
    secret: str,
    *,
    ts_header: str,
    nonce_header: str,
    sig_header: str,
    body_bytes: bytes,
    now_ts: int | None = None,
    max_skew_s: int = MAX_TIMESTAMP_SKEW_S,
) -> tuple[dict[str, Any] | None, str | None, int, bool]:
    """Validate headers, signature, and strict MVP enum schema.

    Returns (parsed_payload, error_code, http_status, authenticated_bool).
    """
    if not secret:
        return None, "grok_callback_not_configured", 503, False
    if len(body_bytes) > MAX_CALLBACK_BODY_BYTES:
        return None, "payload_too_large", 413, False

    ts_orig = str(ts_header or "")
    nonce_orig = str(nonce_header or "")
    sig_orig = str(sig_header or "")
    # ASCII-only strict header format checks BEFORE strip() so non-ASCII whitespace (\u00a0/\u3000) is rejected!
    if not ts_orig.isascii() or not nonce_orig.isascii() or not sig_orig.isascii():
        return None, "invalid_header_encoding", 401, False
    ts_raw = ts_orig.strip()
    nonce = nonce_orig.strip()
    sig = sig_orig.strip()

    # Strict lowercase `sha256=<64 lower-hex>` without case folding
    if not _SIG_RE.match(sig):
        return None, "invalid_signature_format", 401, False
    if not _NONCE_RE.match(nonce):
        return None, "invalid_nonce", 401, False
    if not ts_raw or len(ts_raw) > 12 or not ts_raw.isdigit():
        return None, "invalid_timestamp", 401, False
    ts_int = int(ts_raw)
    now_i = int(now_ts if now_ts is not None else time.time())
    if abs(now_i - ts_int) > max(10, int(max_skew_s)):
        return None, "timestamp_out_of_window", 401, False

    try:
        obj = json.loads(body_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError, ValueError, RecursionError):
        return None, "invalid_json", 400, False
    if not isinstance(obj, dict):
        return None, "invalid_json", 400, False

    event_id_orig = obj.get("event_id")
    if not isinstance(event_id_orig, str) or not event_id_orig.isascii():
        return None, "invalid_event_id", 400, False
    event_id = event_id_orig.strip()
    if not _EVENT_ID_RE.match(event_id):
        return None, "invalid_event_id", 400, False

    expected_sig = compute_canonical_signature(
        secret,
        ts=ts_int,
        nonce=nonce,
        event_id=event_id,
        body_bytes=body_bytes,
    )
    if not hmac.compare_digest(sig, expected_sig):
        return None, "invalid_signature", 401, False

    # Authenticated from this point onward! Validate strict enum schema (MVP: SILENT_ARCHIVE | QUEUE_DRAFT)
    track_raw = obj.get("track")
    if not isinstance(track_raw, str) or not track_raw.isascii():
        return None, "invalid_track", 400, True
    track = track_raw.strip().upper()
    if track not in MVP_ALLOWED_TRACKS:
        return None, "invalid_track", 400, True

    def _strict_utf8_text(val: Any) -> str | None:
        if val is None:
            return ""
        if not isinstance(val, str):
            return None
        try:
            val.encode("utf-8", errors="strict")
        except UnicodeEncodeError:
            return None
        return val

    raw_summary = _strict_utf8_text(obj.get("summary"))
    raw_draft = _strict_utf8_text(obj.get("draft_reply"))
    raw_reason = _strict_utf8_text(obj.get("reason"))
    if raw_summary is None or raw_draft is None or raw_reason is None:
        return None, "invalid_text_encoding", 400, True

    summary = redact_local(raw_summary, max_len=36)
    draft_reply = raw_draft.replace("\x00", "").strip()
    if len(draft_reply) > MAX_GROK_DRAFT_REPLY_CHARS:
        return None, "draft_reply_too_long", 400, True
    if track == "QUEUE_DRAFT" and not draft_reply:
        return None, "empty_draft_reply", 400, True

    reason = redact_local(raw_reason, max_len=160)
    raw_facts = obj.get("facts_found")
    facts: list[str] = []
    if raw_facts is not None:
        if not isinstance(raw_facts, list):
            return None, "invalid_text_encoding", 400, True
        validated_facts: list[str] = []
        for item in raw_facts:
            item_s = _strict_utf8_text(item)
            if item_s is None:
                return None, "invalid_text_encoding", 400, True
            validated_facts.append(item_s)
        for item_s in validated_facts[:3]:
            cleaned = redact_local(item_s, max_len=100)
            if cleaned:
                facts.append(cleaned)

    return (
        {
            "event_id": event_id,
            "nonce": nonce,
            "ts": ts_int,
            "track": track,
            "summary": summary,
            "draft_reply": draft_reply,
            "reason": reason,
            "facts_found": facts,
        },
        None,
        200,
        True,
    )


def handle_grok_callback(
    store: HubStore,
    *,
    secret: str,
    ts_header: str,
    nonce_header: str,
    sig_header: str,
    body_bytes: bytes,
    now_ts: int | None = None,
    auth_limiter: SlidingWindowRateLimiter | None = None,
) -> tuple[int, dict[str, Any]]:
    """Verify signed callback, check authenticated rate limit, and atomically apply inside HubStore."""
    parsed, err, code, is_authed = verify_grok_callback_request(
        secret,
        ts_header=ts_header,
        nonce_header=nonce_header,
        sig_header=sig_header,
        body_bytes=body_bytes,
        now_ts=now_ts,
    )
    if is_authed and auth_limiter is not None and not auth_limiter.allow():
        log_event("warn", "grok_bus", "callback_rate_limited_auth", meta={"http_code": 429})
        return 429, {"ok": False, "error": "rate_limited"}

    if err or parsed is None:
        log_event("warn", "grok_bus", "callback_rejected", detail=err or "invalid", meta={"http_code": code})
        return code, {"ok": False, "error": err or "invalid"}

    res = store.atomic_apply_grok_decision(
        event_id=parsed["event_id"],
        nonce=parsed["nonce"],
        track=parsed["track"],
        summary=parsed["summary"],
        draft_reply=parsed["draft_reply"],
        reason=parsed["reason"],
        facts_found=parsed["facts_found"],
        decision_raw_json=json.dumps(parsed, ensure_ascii=False),
        now_ts=now_ts,
    )
    http_code = int(res.pop("http_code", 200 if res.get("ok") else 400))
    log_event(
        "info" if res.get("ok") else "warn",
        "grok_bus",
        "callback_applied",
        detail=str(res.get("error") or ""),
        meta={
            "ok": bool(res.get("ok")),
            "http_code": http_code,
            "event_id": parsed["event_id"],
            "track": parsed["track"],
            "decision_id": res.get("decision_id", 0),
        },
    )
    return http_code, res


def read_and_handle_grok_http_post(
    handler: http.server.BaseHTTPRequestHandler,
    *,
    db_path: Path,
    secret: str,
    hub_token: str,
    webhook_key: str,
    unauth_limiter: SlidingWindowRateLimiter,
    auth_limiter: SlidingWindowRateLimiter,
    read_timeout_s: float = DEFAULT_READ_TIMEOUT_S,
    body_read_sem: threading.BoundedSemaphore | None = None,
) -> tuple[int, dict[str, Any]]:
    """Unified hardened HTTP boundary for POST /v1/grok/decision shared by Hub & standalone callback server."""
    if not secret:
        return 503, {"ok": False, "error": "grok_callback_not_configured"}
    if hub_token and hmac.compare_digest(secret, hub_token):
        return 503, {"ok": False, "error": "grok_secret_must_be_isolated"}
    if webhook_key and hmac.compare_digest(secret, webhook_key):
        return 503, {"ok": False, "error": "grok_secret_must_be_isolated"}

    # Reject Transfer-Encoding (smuggling/chunked bypass) and duplicate/missing/non-ASCII/oversized Content-Length
    if handler.headers.get_all("Transfer-Encoding"):
        handler.close_connection = True
        return 400, {"ok": False, "error": "chunked_not_supported"}
    cl_headers = handler.headers.get_all("Content-Length") or []
    if len(cl_headers) != 1:
        handler.close_connection = True
        return 400, {"ok": False, "error": "invalid_content_length"}
    cl_orig = str(cl_headers[0])
    if not cl_orig.isascii():
        handler.close_connection = True
        return 400, {"ok": False, "error": "invalid_content_length"}
    cl_raw = cl_orig.strip()
    if not cl_raw or len(cl_raw) > 10 or not cl_raw.isdigit():
        handler.close_connection = True
        return 400, {"ok": False, "error": "invalid_content_length"}
    try:
        content_len = int(cl_raw)
    except ValueError:
        handler.close_connection = True
        return 400, {"ok": False, "error": "invalid_content_length"}
    if content_len <= 0:
        handler.close_connection = True
        return 400, {"ok": False, "error": "empty_body"}
    if content_len > MAX_CALLBACK_BODY_BYTES:
        handler.close_connection = True
        return 413, {"ok": False, "error": "payload_too_large"}

    # Pre-read strict header validation: reject missing/malformed/expired headers in O(1) BEFORE touching rfile!
    sig_orig = str(handler.headers.get("X-RayNeo-Signature") or "")
    ts_orig = str(handler.headers.get("X-RayNeo-Timestamp") or "")
    nonce_orig = str(handler.headers.get("X-RayNeo-Nonce") or "")
    header_err = ""
    if not sig_orig.isascii() or not ts_orig.isascii() or not nonce_orig.isascii():
        header_err = "invalid_header_encoding"
    elif not _SIG_RE.match(sig_orig.strip()):
        header_err = "invalid_signature_format"
    elif not _NONCE_RE.match(nonce_orig.strip()):
        header_err = "invalid_nonce"
    else:
        ts_clean = ts_orig.strip()
        if not ts_clean or len(ts_clean) > 12 or not ts_clean.isdigit():
            header_err = "invalid_timestamp"
        elif abs(int(time.time()) - int(ts_clean)) > MAX_TIMESTAMP_SKEW_S:
            header_err = "timestamp_out_of_window"
    if header_err:
        handler.close_connection = True
        if not unauth_limiter.allow():
            return 429, {"ok": False, "error": "rate_limited"}
        log_event("warn", "grok_bus", "callback_rejected", detail=header_err, meta={"http_code": 401})
        return 401, {"ok": False, "error": header_err}

    if body_read_sem is not None and not body_read_sem.acquire(blocking=False):
        handler.close_connection = True
        return 503, {"ok": False, "error": "server_busy"}

    prev_timeout = handler.connection.gettimeout()
    deadline = time.monotonic() + max(0.2, float(read_timeout_s))
    try:
        chunks: list[bytes] = []
        remaining = content_len
        while remaining > 0:
            left = deadline - time.monotonic()
            if left <= 0:
                handler.close_connection = True
                unauth_limiter.allow()
                return 408, {"ok": False, "error": "read_timeout"}
            handler.connection.settimeout(max(0.05, left))
            chunk = handler.rfile.read1(remaining) if hasattr(handler.rfile, "read1") else handler.rfile.read(remaining)
            if not chunk:
                handler.close_connection = True
                unauth_limiter.allow()
                return 400, {"ok": False, "error": "truncated_body"}
            chunks.append(chunk)
            remaining -= len(chunk)
        body = b"".join(chunks)
    except (socket.timeout, TimeoutError):
        handler.close_connection = True
        unauth_limiter.allow()
        return 408, {"ok": False, "error": "read_timeout"}
    except OSError:
        handler.close_connection = True
        unauth_limiter.allow()
        return 400, {"ok": False, "error": "read_error"}
    finally:
        try:
            handler.connection.settimeout(prev_timeout)
        except OSError:
            pass
        if body_read_sem is not None:
            body_read_sem.release()

    if len(body) != content_len:
        handler.close_connection = True
        unauth_limiter.allow()
        return 400, {"ok": False, "error": "truncated_body"}

    # Verify signature BEFORE opening SQLite; failed signatures charge unauth_limiter (cannot starve auth_limiter!)
    parsed, err, code, is_authed = verify_grok_callback_request(
        secret,
        ts_header=ts_orig,
        nonce_header=nonce_orig,
        sig_header=sig_orig,
        body_bytes=body,
    )
    if not is_authed:
        if not unauth_limiter.allow():
            return 429, {"ok": False, "error": "rate_limited"}
        log_event("warn", "grok_bus", "callback_rejected", detail=err or "invalid", meta={"http_code": code})
        return code, {"ok": False, "error": err or "invalid"}

    if not auth_limiter.allow():
        log_event("warn", "grok_bus", "callback_rate_limited_auth", meta={"http_code": 429})
        return 429, {"ok": False, "error": "rate_limited"}
    if err or parsed is None:
        log_event("warn", "grok_bus", "callback_rejected", detail=err or "invalid", meta={"http_code": code})
        return code, {"ok": False, "error": err or "invalid"}

    store = HubStore(db_path)
    try:
        res = store.atomic_apply_grok_decision(
            event_id=parsed["event_id"],
            nonce=parsed["nonce"],
            track=parsed["track"],
            summary=parsed["summary"],
            draft_reply=parsed["draft_reply"],
            reason=parsed["reason"],
            facts_found=parsed["facts_found"],
            decision_raw_json=json.dumps(parsed, ensure_ascii=False),
        )
        http_code = int(res.pop("http_code", 200 if res.get("ok") else 400))
        log_event(
            "info" if res.get("ok") else "warn",
            "grok_bus",
            "callback_applied",
            detail=str(res.get("error") or ""),
            meta={
                "ok": bool(res.get("ok")),
                "http_code": http_code,
                "event_id": parsed["event_id"],
                "track": parsed["track"],
                "decision_id": res.get("decision_id", 0),
            },
        )
        return http_code, res
    finally:
        store.close()


def collect_and_buffer_watch_events(
    store: HubStore,
    *,
    latest_path: Path = DEFAULT_SWATO_LATEST,
    env_file: Path = DEFAULT_ENV_FILE,
    vip_cfg_path: Path | None = None,
    now_ts: int | None = None,
) -> dict[str, Any]:
    """Read raw watch digest directly, redact untruncated text FIRST (strip senders/URLs), alias with local salt, buffer to SQLite."""
    if not latest_path.exists():
        return {"ok": True, "buffered": 0, "coalesced": 0, "skipped_egress": 0, "skipped_l0": 0}
    try:
        data = json.loads(latest_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {"ok": False, "buffered": 0, "coalesced": 0, "skipped_egress": 0, "skipped_l0": 0}
    if not isinstance(data, dict):
        return {"ok": False, "buffered": 0, "coalesced": 0, "skipped_egress": 0, "skipped_l0": 0}

    vip_cfg = load_vip_radar_config(vip_cfg_path) if vip_cfg_path else load_vip_radar_config()
    excluded = list(vip_cfg.get("excluded_names") or [])
    alias_salt = resolve_alias_salt(env_file)

    rows_with_source: list[tuple[str, dict[str, Any]]] = []
    for row in (data.get("urgent_clients") or [])[:4]:
        if isinstance(row, dict):
            rows_with_source.append(("swato_client", row))
    for row in (data.get("urgent_suppliers") or [])[:4]:
        if isinstance(row, dict):
            rows_with_source.append(("swato_supplier", row))

    buffered = 0
    coalesced = 0
    skipped_egress = 0
    skipped_l0 = 0

    for source, row in rows_with_source:
        if row.get("last_by_us") is True:
            skipped_l0 += 1
            continue
        target_chat = (row.get("display") or row.get("remark") or row.get("nick") or "").strip()
        if not target_chat:
            skipped_l0 += 1
            continue
        if not is_chat_allowed_for_grok_egress(target_chat, env_file=env_file, excluded_names=excluded):
            skipped_egress += 1
            continue

        raw_snippets = row.get("snippets") or []
        known_names: list[str] = [
            target_chat,
            str(row.get("remark") or "").strip(),
            str(row.get("nick") or "").strip(),
        ]
        for s in raw_snippets:
            if isinstance(s, dict):
                snd = str(s.get("sender") or "").strip()
                if snd:
                    known_names.append(snd)
        raw_texts = [
            str(s.get("text") or "").strip()
            for s in raw_snippets[-4:]
            if isinstance(s, dict) and str(s.get("text") or "").strip()
        ]
        if not raw_texts:
            skipped_l0 += 1
            continue
        if all(_ACK_ONLY_RE.match(t) for t in raw_texts):
            skipped_l0 += 1
            continue

        # Codex P1-5 + R2: strip sender/chat names even when repeated inside text, plus bare domains/URLs/secrets BEFORE clipping!
        redacted_snips = [redact_for_grok_egress(t, max_len=80, known_names=known_names) for t in raw_texts]
        redacted_snips = [s for s in redacted_snips if s]
        if not redacted_snips:
            skipped_l0 += 1
            continue

        last_time = str(row.get("last_time") or "")
        mins_ago = int(row.get("mins_ago") or 0)
        reasons = [str(r) for r in (row.get("reasons") or [])]
        project = guess_project_id(target_chat, f"{target_chat} {' '.join(reasons)} {' '.join(redacted_snips)}")
        chat_key = f"{source}:{target_chat}"
        opaque_alias = chat_alias(chat_key, salt=alias_salt)
        fp_src = f"{chat_key}|{last_time}|{'|'.join(redacted_snips)}".encode("utf-8")
        fingerprint = hashlib.sha256(fp_src).hexdigest()[:20]

        res = store.buffer_grok_event(
            chat_key=chat_key,
            chat_alias=opaque_alias,
            target_chat=target_chat,
            project=project,
            source=source,
            fingerprint=fingerprint,
            snippets=redacted_snips,
            minutes_waiting=mins_ago,
            now_ts=now_ts,
        )
        if res["action"] == "buffered":
            buffered += 1
        elif res["action"] == "coalesced":
            coalesced += 1

    return {
        "ok": True,
        "buffered": buffered,
        "coalesced": coalesced,
        "skipped_egress": skipped_egress,
        "skipped_l0": skipped_l0,
    }


def build_grok_webhook_payload(
    dispatch_row: dict[str, Any],
    *,
    callback_url: str = "",
) -> dict[str, Any]:
    """Build strictly redacted, sender-free, aliased JSON payload for direct Grok Routine webhook POST."""
    try:
        p = json.loads(str(dispatch_row.get("payload_json") or "{}"))
    except json.JSONDecodeError:
        p = {}
    snippets = [redact_for_grok_egress(str(s), max_len=80) for s in (p.get("snippets") or [])][:4]
    allowed_tracks = sorted(MVP_ALLOWED_TRACKS)
    payload: dict[str, Any] = {
        "protocol": GROK_BUS_PROTOCOL,
        "event_id": str(dispatch_row["event_id"]),
        "chat_alias": str(dispatch_row["chat_alias"]),
        "project": str(dispatch_row.get("project") or "general"),
        "source": str(dispatch_row.get("source") or "wechat_watch"),
        "minutes_waiting": int(p.get("minutes_waiting") or 0),
        "snippets": [s for s in snippets if s],
        "allowed_tracks": allowed_tracks,
        "response_schema": {
            "event_id": str(dispatch_row["event_id"]),
            "track": "|".join(allowed_tracks),
            "summary": "<=36 chars",
            "draft_reply": f"<={MAX_GROK_DRAFT_REPLY_CHARS} chars (required for QUEUE_DRAFT)",
            "reason": "<=160 chars",
            "facts_found": ["optional <=3 items, <=100 chars each"],
        },
    }
    if callback_url.strip():
        payload["callback_url"] = callback_url.strip()
    return payload


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req: Any, fp: Any, code: int, msg: str, headers: Any, newurl: str) -> None:
        raise urllib.error.HTTPError(req.full_url, code, "redirect_blocked", headers, fp)


def _default_webhook_poster(url: str, key: str, payload: dict[str, Any], timeout_s: float = 15.0) -> tuple[bool, str]:
    parsed = urllib.parse.urlsplit(url.strip())
    if parsed.scheme.lower() != "https" or not parsed.hostname:
        return False, "webhook_requires_https"
    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    req = urllib.request.Request(
        url.strip(),
        data=body,
        headers={
            "Content-Type": "application/json; charset=utf-8",
            "Authorization": f"Bearer {key}",
            "User-Agent": "RayNeoHub-GrokBus/1.0",
        },
        method="POST",
    )
    opener = urllib.request.build_opener(_NoRedirectHandler())
    try:
        with opener.open(req, timeout=timeout_s) as resp:
            ok = 200 <= int(resp.status) < 300
            return ok, f"http_{resp.status}"
    except urllib.error.HTTPError as exc:
        if exc.reason == "redirect_blocked":
            return False, "redirect_blocked"
        return False, f"http_{exc.code}"
    except Exception as exc:
        return False, type(exc).__name__


def flush_due_grok_dispatches(
    store: HubStore,
    *,
    env_file: Path = DEFAULT_ENV_FILE,
    vip_cfg_path: Path | None = None,
    poster: Callable[[str, str, dict[str, Any]], tuple[bool, str]] | None = None,
    debounce_s: int | None = None,
    max_wait_s: int | None = None,
    timeout_s: int | None = None,
    lease_s: int = DEFAULT_SENDING_LEASE_S,
    max_batch: int = 10,
    now_ts: int | None = None,
) -> dict[str, Any]:
    """Claim one due event at a time (fresh lease per POST), re-verify egress & live lease before POST, and track truthful outcomes."""
    deb_s = debounce_s if debounce_s is not None else int(get_config("GROK_DEBOUNCE_SECONDS", str(DEFAULT_DEBOUNCE_S), env_file) or DEFAULT_DEBOUNCE_S)
    max_s = max_wait_s if max_wait_s is not None else int(get_config("GROK_MAX_WAIT_SECONDS", str(DEFAULT_MAX_WAIT_S), env_file) or DEFAULT_MAX_WAIT_S)
    t_s = timeout_s if timeout_s is not None else int(get_config("GROK_TIMEOUT_SECONDS", str(DEFAULT_TIMEOUT_FALLBACK_S), env_file) or DEFAULT_TIMEOUT_FALLBACK_S)
    callback_url = get_config("GROK_CALLBACK_PUBLIC_URL", "", env_file).strip()

    do_post = poster or _default_webhook_poster
    claimed_total = 0
    sent = 0
    revoked = 0
    failed_fb = 0
    skipped_stale = 0

    for _ in range(max(1, int(max_batch))):
        claimed = store.claim_due_grok_events(
            debounce_s=deb_s,
            max_wait_s=max_s,
            timeout_s=t_s,
            lease_s=lease_s,
            limit=1,
            now_ts=now_ts,
        )
        if not claimed:
            break
        row = claimed[0]
        claimed_total += 1
        eid = str(row["event_id"])
        expected_lease = int(row.get("lease_until") or 0)

        # Re-read live config & live dispatch row right before HTTP POST (handles concurrent revocation, supersede, or lease expiry!)
        vip_cfg = load_vip_radar_config(vip_cfg_path) if vip_cfg_path else load_vip_radar_config()
        excluded = list(vip_cfg.get("excluded_names") or [])
        wh_url, wh_key = resolve_grok_webhook_config(env_file)

        if not is_chat_allowed_for_grok_egress(str(row["target_chat"]), env_file=env_file, excluded_names=excluded):
            if store.mark_grok_dispatch_revoked(eid, "egress_revoked_before_send"):
                revoked += 1
                log_event("info", "grok_bus", "dispatch_revoked", meta={"event_id": eid})
            continue
        if not wh_url or not wh_key:
            fb = store.atomic_fallback_grok_dispatch(eid, reason="grok_webhook_unconfigured", now_ts=now_ts)
            if fb.get("ok"):
                failed_fb += 1
            continue

        live = store.get_grok_dispatch(eid)
        pre_post_now = int(now_ts if now_ts is not None else time.time())
        if (
            not live
            or str(live.get("status")) != "sending"
            or (expected_lease > 0 and int(live.get("lease_until") or 0) != expected_lease)
            or (int(live.get("lease_until") or 0) > 0 and pre_post_now >= int(live["lease_until"]))
        ):
            skipped_stale += 1
            log_event("warn", "grok_bus", "dispatch_aborted_stale_lease", meta={"event_id": eid})
            continue

        payload = build_grok_webhook_payload(row, callback_url=callback_url)
        ok, detail = do_post(wh_url, wh_key, payload)
        if ok:
            marked = store.mark_grok_dispatch_sent(eid, timeout_s=t_s, now_ts=now_ts)
            if marked:
                sent += 1
                log_event("info", "grok_bus", "dispatch_sent", detail=detail, meta={"event_id": eid, "chat_alias": row["chat_alias"]})
            else:
                after = store.get_grok_dispatch(eid)
                if after and str(after.get("status")) == "decided":
                    sent += 1
                    log_event("info", "grok_bus", "dispatch_fast_decided", detail=detail, meta={"event_id": eid})
                else:
                    skipped_stale += 1
                    log_event("warn", "grok_bus", "dispatch_sent_superseded", detail=detail, meta={"event_id": eid})
        else:
            fb = store.atomic_fallback_grok_dispatch(eid, reason=f"grok_webhook_failed:{detail}", now_ts=now_ts)
            if fb.get("ok"):
                failed_fb += 1
            log_event("warn", "grok_bus", "dispatch_failed_fallback", detail=detail, meta={"event_id": eid})
    return {
        "claimed": claimed_total,
        "sent": sent,
        "revoked": revoked,
        "failed_fallback": failed_fb,
        "skipped_stale": skipped_stale,
    }


def sweep_and_fallback_expired_dispatches(
    store: HubStore,
    *,
    env_file: Path = DEFAULT_ENV_FILE,
    timeout_s: int | None = None,
    now_ts: int | None = None,
) -> dict[str, Any]:
    """Atomically recover BOTH timed-out `sent` dispatches and crashed `sending` leases into local L1 items."""
    t_s = timeout_s if timeout_s is not None else int(get_config("GROK_TIMEOUT_SECONDS", str(DEFAULT_TIMEOUT_FALLBACK_S), env_file) or DEFAULT_TIMEOUT_FALLBACK_S)
    recovered = store.atomic_sweep_expired_grok_dispatches(timeout_s=t_s, now_ts=now_ts)
    for item in recovered:
        log_event("warn", "grok_bus", "dispatch_timeout_fallback", detail=item["reason"], meta={"event_id": item["event_id"], "decision_id": item["decision_id"]})
    return {
        "expired": len(recovered),
        "fallback_decision_ids": [int(r["decision_id"]) for r in recovered if int(r["decision_id"]) > 0],
    }


def run_grok_bus_tick(
    store: HubStore,
    *,
    latest_path: Path = DEFAULT_SWATO_LATEST,
    env_file: Path = DEFAULT_ENV_FILE,
    vip_cfg_path: Path | None = None,
    poster: Callable[[str, str, dict[str, Any]], tuple[bool, str]] | None = None,
    now_ts: int | None = None,
) -> dict[str, Any]:
    """Single non-blocking maintenance tick: sweep expired FIRST (prevent superseding expired events), then collect & flush."""
    sw = sweep_and_fallback_expired_dispatches(store, env_file=env_file, now_ts=now_ts)
    col = collect_and_buffer_watch_events(store, latest_path=latest_path, env_file=env_file, vip_cfg_path=vip_cfg_path, now_ts=now_ts)
    fl = flush_due_grok_dispatches(store, env_file=env_file, vip_cfg_path=vip_cfg_path, poster=poster, now_ts=now_ts)
    return {"collect": col, "flush": fl, "sweep": sw}


def create_grok_callback_server(
    *,
    host: str = "127.0.0.1",
    port: int = 8779,
    db_path: Path = DEFAULT_DB,
    env_file: Path = DEFAULT_ENV_FILE,
    callback_secret: str | None = None,
    hub_token: str | None = None,
    webhook_key: str | None = None,
    unauth_rate_limit_per_min: int = DEFAULT_UNAUTH_RATE_LIMIT_PER_MIN,
    auth_rate_limit_per_min: int = DEFAULT_AUTH_RATE_LIMIT_PER_MIN,
    read_timeout_s: float = DEFAULT_READ_TIMEOUT_S,
    max_concurrent_reads: int = 16,
    max_workers: int = 32,
) -> http.server.ThreadingHTTPServer:
    """Dedicated single-route callback server (ONLY /health and POST /v1/grok/decision) with bounded concurrency."""
    secret = callback_secret if callback_secret is not None else get_config("GROK_CALLBACK_SECRET", "", env_file).strip()
    resolved_hub_tok = hub_token if hub_token is not None else get_config("HUB_API_TOKEN", "", env_file).strip()
    _, env_wh_key = resolve_grok_webhook_config(env_file)
    resolved_wh_key = webhook_key if webhook_key is not None else env_wh_key
    unauth_limiter = SlidingWindowRateLimiter(max_requests=unauth_rate_limit_per_min, window_s=60.0)
    auth_limiter = SlidingWindowRateLimiter(max_requests=auth_rate_limit_per_min, window_s=60.0)
    body_sem = threading.BoundedSemaphore(max(1, int(max_concurrent_reads)))

    class CallbackHandler(HeaderDeadlineHTTPRequestHandler):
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

        def do_GET(self) -> None:
            if urllib.parse.urlsplit(self.path).path == "/health":
                return self._send_json(200, {"ok": True, "service": "rayneo-grok-callback"})
            return self._send_json(404, {"error": "not_found"})

        def do_POST(self) -> None:
            if urllib.parse.urlsplit(self.path).path != "/v1/grok/decision":
                return self._send_json(404, {"error": "not_found"})
            code, res = read_and_handle_grok_http_post(
                self,
                db_path=db_path,
                secret=secret,
                hub_token=resolved_hub_tok,
                webhook_key=resolved_wh_key,
                unauth_limiter=unauth_limiter,
                auth_limiter=auth_limiter,
                read_timeout_s=read_timeout_s,
                body_read_sem=body_sem,
            )
            return self._send_json(code, res)

    return BoundedThreadingHTTPServer(
        (host, int(port)),
        CallbackHandler,
        max_workers=max_workers,
        header_timeout_s=read_timeout_s,
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="RayNeoHub <-> Grok Bot Fast-Bus CLI")
    parser.add_argument("--db", type=Path, default=DEFAULT_DB)
    parser.add_argument("--env-file", type=Path, default=DEFAULT_ENV_FILE)
    sub = parser.add_subparsers(dest="cmd", required=True)

    sub.add_parser("doctor", help="Check Grok Fast-Bus config, secret isolation, and pending dispatches")
    sub.add_parser("init-secret", help="Generate dedicated GROK_CALLBACK_SECRET (0600) if missing")
    sub.add_parser("tick", help="Run one buffer -> flush -> timeout-sweep tick")

    p_serve = sub.add_parser("serve-callback", help="Run isolated single-route callback server (for Cloudflare Tunnel)")
    p_serve.add_argument("--host", default="127.0.0.1")
    p_serve.add_argument("--port", type=int, default=8779)

    args = parser.parse_args(argv)
    if args.cmd == "init-secret":
        ensure_grok_callback_secret(args.env_file)
        print(json.dumps({"ok": True, "secret_configured": True}, ensure_ascii=False))
        return 0

    if args.cmd == "doctor":
        wh_url, wh_key = resolve_grok_webhook_config(args.env_file)
        cb_secret = get_config("GROK_CALLBACK_SECRET", "", args.env_file).strip()
        alias_salt = get_config("GROK_ALIAS_SALT", "", args.env_file).strip()
        hub_tok = get_config("HUB_API_TOKEN", "", args.env_file).strip()
        allow_all, chats = get_allowed_grok_egress_chats(args.env_file)
        store = HubStore(args.db)
        try:
            recent = store.list_recent_grok_dispatches(limit=10)
        finally:
            store.close()
        print(
            json.dumps(
                {
                    "ok": True,
                    "grok_bus_enabled": get_config("GROK_BUS_ENABLED", "", args.env_file).strip() == "1",
                    "webhook_configured": bool(wh_url and wh_key),
                    "webhook_is_https": wh_url.lower().startswith("https://") if wh_url else False,
                    "callback_secret_configured": bool(cb_secret),
                    "callback_secret_isolated": (not cb_secret) or (cb_secret != hub_tok and cb_secret != wh_key),
                    "alias_salt_configured": bool(alias_salt),
                    "alias_salt_isolated": (not alias_salt) or (alias_salt != cb_secret and alias_salt != wh_key),
                    "callback_public_url_configured": bool(get_config("GROK_CALLBACK_PUBLIC_URL", "", args.env_file).strip()),
                    "egress_allow_all": allow_all,
                    "egress_chat_count": len(chats),
                    "recent_dispatches": [
                        {"event_id": r["event_id"], "chat_alias": r["chat_alias"], "status": r["status"], "decision_id": r["decision_id"]}
                        for r in recent
                    ],
                },
                ensure_ascii=False,
                indent=2,
            )
        )
        return 0

    if args.cmd == "tick":
        store = HubStore(args.db)
        try:
            print(json.dumps(run_grok_bus_tick(store, env_file=args.env_file), ensure_ascii=False, indent=2))
        finally:
            store.close()
        return 0

    if args.cmd == "serve-callback":
        ensure_grok_callback_secret(args.env_file)
        srv = create_grok_callback_server(
            host=args.host,
            port=args.port,
            db_path=args.db,
            env_file=args.env_file,
        )
        print(json.dumps({"listening": f"http://{args.host}:{args.port}", "route": "POST /v1/grok/decision"}, ensure_ascii=False), flush=True)
        try:
            srv.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            srv.server_close()
        return 0
    return 1


if __name__ == "__main__":
    sys.exit(main())
