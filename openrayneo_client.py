"""Loopback HTTP client for OpenRayneoBridge (macOS) API."""
from __future__ import annotations

import http.client
import json
import os
import threading
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

DEFAULT_ENV_FILE = Path.home() / ".config" / "rayneo-hub" / "env"


def load_env_file(path: Path = DEFAULT_ENV_FILE) -> dict[str, str]:
    values: dict[str, str] = {}
    if not path.exists():
        return values
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        values[k.strip()] = v.strip().strip('"').strip("'")
    return values


def get_config(key: str, default: str = "", env_file: Path = DEFAULT_ENV_FILE) -> str:
    if key in os.environ and os.environ[key].strip():
        return os.environ[key].strip()
    return load_env_file(env_file).get(key, default).strip()


class OpenRayneoError(RuntimeError):
    def __init__(self, status: int, message: str, payload: Any = None) -> None:
        super().__init__(f"HTTP {status}: {message}")
        self.status = status
        self.payload = payload


class OpenRayneoClient:
    """Strict loopback client matching OpenRayneo's openrayneo-api contract."""

    def __init__(
        self,
        base_url: str | None = None,
        token: str | None = None,
        timeout: float = 30.0,
        env_file: Path = DEFAULT_ENV_FILE,
    ) -> None:
        resolved_url = base_url or get_config("OPENRAYNEO_API_URL", "http://127.0.0.1:8765", env_file)
        resolved_token = token if token is not None else get_config("OPENRAYNEO_API_TOKEN", "", env_file)
        parsed = urlsplit(resolved_url)
        if parsed.scheme != "http" or parsed.hostname not in {"127.0.0.1", "localhost"} or parsed.port is None:
            raise ValueError(f"OPENRAYNEO_API_URL must be loopback http://127.0.0.1:PORT, got: {resolved_url!r}")
        self.host = "127.0.0.1"
        self.port = parsed.port
        self.token = resolved_token
        self.timeout = timeout
        self._active_caption_sid: str | None = None
        self._hud_lock = threading.Lock()
        self._hud_stop_timer: threading.Timer | None = None
        self._hud_gen: int = 0

    def _schedule_hud_auto_stop(self, sid: str, duration_s: float) -> int:
        """Auto-stop our owned /v1/captions session after duration_s using (sid, gen) guard so refreshes never race."""
        with self._hud_lock:
            self._hud_gen += 1
            gen = self._hud_gen
            if self._hud_stop_timer is not None:
                self._hud_stop_timer.cancel()
                self._hud_stop_timer = None
            if duration_s > 0:
                timer = threading.Timer(max(0.1, float(duration_s)), self._auto_stop_caption, args=(sid, gen))
                timer.daemon = True
                self._hud_stop_timer = timer
                timer.start()
            return gen

    def _auto_stop_caption(self, expected_sid: str, expected_gen: int) -> None:
        with self._hud_lock:
            if self._active_caption_sid != expected_sid or self._hud_gen != expected_gen:
                return
            self._active_caption_sid = None
            self._hud_stop_timer = None
        try:
            self._request("POST", "/v1/captions/stop", {"sid": expected_sid}, timeout=max(self.timeout, 5.0))
        except Exception:
            pass

    def _request(
        self,
        method: str,
        path: str,
        body: dict[str, Any] | None = None,
        *,
        timeout: float | None = None,
    ) -> tuple[int, Any]:
        if not (path == "/health" or path.startswith("/v1/")):
            raise ValueError(f"Unsupported path: {path}")
        headers: dict[str, str] = {}
        if not (method == "GET" and path == "/health"):
            if not self.token:
                raise ValueError("OPENRAYNEO_API_TOKEN is required for /v1/* endpoints")
            headers["Authorization"] = f"Bearer {self.token}"
        encoded: bytes | None = None
        if body is not None:
            encoded = json.dumps(body, ensure_ascii=False).encode("utf-8")
            headers["Content-Type"] = "application/json"
        eff_timeout = self.timeout if timeout is None else float(timeout)
        conn = http.client.HTTPConnection(self.host, self.port, timeout=eff_timeout)
        try:
            conn.request(method, path, body=encoded, headers=headers)
            resp = conn.getresponse()
            raw = resp.read().decode("utf-8", errors="replace")
            payload = json.loads(raw) if raw.strip() else {}
            if not (200 <= resp.status < 300):
                raise OpenRayneoError(resp.status, str(payload.get("error", raw[:200])), payload)
            return resp.status, payload
        finally:
            conn.close()

    def health(self) -> dict[str, Any]:
        _, data = self._request("GET", "/health")
        return data

    def local_service_ready(self) -> bool:
        """True whenever OpenRayneoBridge local HTTP service is alive (even in --local-services-only mode)."""
        try:
            return bool(self.health().get("ok"))
        except Exception:
            return False

    def device(self) -> dict[str, Any]:
        _, data = self._request("GET", "/v1/device")
        return data

    def send_notification(self, title: str, body: str, app_name: str = "RayNeoHub") -> dict[str, Any]:
        _, data = self._request(
            "POST",
            "/v1/notifications",
            {"title": title[:60], "body": body[:240], "appName": app_name},
            timeout=max(self.timeout, 5.0),
        )
        return data

    def show_hud_overlay(self, title: str, body: str, duration_s: float = 15.0) -> dict[str, Any]:
        """Display crisp 1-screen text HUD via /v1/captions/* (font_size=1 fits ~110 CJK chars cleanly; never steals 409 sessions)."""
        clear_ms = int(duration_s * 1000) if duration_s > 0 else 15000
        full_text = f"{title[:36]}\n{body[:150]}".strip()

        # 1. Reuse our own active caption session if still valid
        # P1-4 fix: pre-bump generation & cancel old timer BEFORE calling /v1/captions/text so an old timer NEVER races mid-refresh!
        with self._hud_lock:
            existing_sid = self._active_caption_sid
            if existing_sid:
                self._hud_gen += 1
                if self._hud_stop_timer is not None:
                    self._hud_stop_timer.cancel()
                    self._hud_stop_timer = None
        if existing_sid:
            try:
                self._request(
                    "POST",
                    "/v1/captions/text",
                    {
                        "sid": existing_sid,
                        "text": full_text,
                        "final": True,
                        "clear_after_ms": clear_ms,
                    },
                    timeout=max(self.timeout, 6.0),
                )
                self._schedule_hud_auto_stop(existing_sid, duration_s)
                return {"sent": True, "hud_overlay": True, "channel": "captions", "reused": True, "sid": existing_sid}
            except (OpenRayneoError, TimeoutError, OSError):
                with self._hud_lock:
                    if self._active_caption_sid == existing_sid:
                        self._active_caption_sid = None
                        self._hud_gen += 1

        # 2. Start a fresh clean captions session with compact font_size=1 (Bridge ACK waits up to 8s -> use >=12s timeout!)
        started_sid = ""
        try:
            _, start_data = self._request(
                "POST",
                "/v1/captions/start",
                {"font_size": 1, "content_width": 100, "max_lines": 5},
                timeout=max(self.timeout, 12.0),
            )
            sid = str(start_data.get("sid") or "")
            if start_data.get("accepted", True) is not False and sid:
                started_sid = sid
                with self._hud_lock:
                    self._active_caption_sid = sid
                try:
                    self._request(
                        "POST",
                        "/v1/captions/text",
                        {
                            "sid": sid,
                            "text": full_text,
                            "final": True,
                            "clear_after_ms": clear_ms,
                        },
                        timeout=max(self.timeout, 6.0),
                    )
                except Exception:
                    # P1-4 fix: if initial /v1/captions/text fails after /start, immediately stop & release the SID!
                    with self._hud_lock:
                        if self._active_caption_sid == sid:
                            self._active_caption_sid = None
                            self._hud_gen += 1
                    try:
                        self._request("POST", "/v1/captions/stop", {"sid": sid}, timeout=max(self.timeout, 5.0))
                    except Exception:
                        pass
                    raise
                self._schedule_hud_auto_stop(sid, duration_s)
                return {"sent": True, "hud_overlay": True, "channel": "captions", "reused": False, "sid": sid}
        except (OpenRayneoError, TimeoutError, OSError):
            pass

        # 3. Clean fallback to standard notification (e.g. if captions returned 409 because user is in another mode)
        try:
            notif = self.send_notification(title, body)
            return {"sent": True, "hud_overlay": False, "channel": "notification", "notification": notif}
        except (OpenRayneoError, TimeoutError, OSError) as exc:
            return {"sent": False, "hud_overlay": False, "error": str(exc)}

    def open_teleprompter_reader(
        self,
        title: str,
        text: str,
        *,
        scroll_mode: int = 3,
        countdown: int = 0,
        did: str = "rayneo-hub-reader",
    ) -> dict[str, Any]:
        """Display long scrollable text on RayNeo iO via /v1/teleprompter (scroll=3 enables crown manual scrolling; 35s handshake timeout)."""
        body_text = text.strip()[:6000]
        if not body_text:
            return {"sent": False, "channel": "teleprompter", "error": "empty_text"}
        self.close_hud_overlay()
        payload: dict[str, Any] = {
            "title": (title or "RayNeo Hub 全文")[:60],
            "text": body_text,
            "did": did,
            "speed": 60,
            "settings": {
                "scroll": int(scroll_mode),
                "countdown": max(0, int(countdown)),
                "speed": 60,
                "size": 18,
                "width": 492,
                "leading": 4,
            },
        }
        _, data = self._request("POST", "/v1/teleprompter", payload, timeout=max(self.timeout, 55.0))
        return {
            "sent": True,
            "channel": "teleprompter",
            "scroll": int(scroll_mode),
            "did": str(data.get("did") or did),
            "response": data,
        }

    def stop_teleprompter(self) -> dict[str, Any]:
        """Stop an active teleprompter reader session (returns explicit status/error on failure)."""
        try:
            _, data = self._request("POST", "/v1/teleprompter/stop", {}, timeout=max(self.timeout, 10.0))
            return {"stopped": True, "response": data}
        except OpenRayneoError as exc:
            return {"stopped": False, "status": exc.status, "error": str(exc)}
        except (TimeoutError, OSError) as exc:
            return {"stopped": False, "error": f"{type(exc).__name__}: {exc}"}

    def close_hud_overlay(self) -> None:
        """Stop ONLY our own owned caption session (never disrupt unrelated user sessions)."""
        with self._hud_lock:
            self._hud_gen += 1
            if self._hud_stop_timer is not None:
                self._hud_stop_timer.cancel()
                self._hud_stop_timer = None
            sid = self._active_caption_sid
            self._active_caption_sid = None
        if not sid:
            return
        try:
            self._request("POST", "/v1/captions/stop", {"sid": sid}, timeout=max(self.timeout, 5.0))
        except OpenRayneoError:
            pass

    def stop_caption_sid(self, sid: str) -> dict[str, Any]:
        """Stop an explicit Hub-owned caption SID (used by watcher to clean up short-lived CLI HUD sessions)."""
        clean_sid = sid.strip()
        if not clean_sid:
            return {"stopped": False}
        with self._hud_lock:
            if self._active_caption_sid == clean_sid:
                self._hud_gen += 1
                if self._hud_stop_timer is not None:
                    self._hud_stop_timer.cancel()
                    self._hud_stop_timer = None
                self._active_caption_sid = None
        try:
            _, data = self._request("POST", "/v1/captions/stop", {"sid": clean_sid}, timeout=max(self.timeout, 5.0))
            return {"stopped": True, "response": data}
        except OpenRayneoError as exc:
            return {"stopped": False, "status": exc.status, "error": str(exc)}

    def list_local_todos(self) -> dict[str, Any]:
        _, data = self._request("GET", "/v1/todos/local")
        return data

    def list_todos(self) -> dict[str, Any]:
        _, data = self._request("GET", "/v1/todos")
        return data

    def add_todo(self, title: str, important: bool = False, *, request_id: str | None = None) -> dict[str, Any]:
        # P1-6 & P1-13 fix: Bridge add_todo performs pre-query + BLE write + post-readback (>=15s) and supports idempotent requestID!
        payload: dict[str, Any] = {"title": title[:64], "important": important}
        if request_id:
            payload["requestID"] = str(request_id)[:64]
        _, data = self._request("POST", "/v1/todos", payload, timeout=max(self.timeout, 15.0))
        return data

    def delete_todo(self, event_id: str) -> dict[str, Any]:
        _, data = self._request("DELETE", f"/v1/todos/{event_id}", timeout=max(self.timeout, 15.0))
        return data

    def poll_agent_events(self, after: int = 0) -> dict[str, Any]:
        _, data = self._request("GET", "/v1/agent/events", {"after": after})
        return data

    def reply_agent_event(self, event: dict[str, Any], text: str, title: str = "RayNeoHub") -> dict[str, Any]:
        target = event.get("replyTarget") or {}
        path = target.get("path")
        if path == "/v1/assistant/native/reply" and target.get("wakeID"):
            _, data = self._request(
                "POST",
                path,
                {"wakeID": str(target["wakeID"]), "text": text[:400], "query": str(event.get("text", ""))[:120]},
                timeout=max(self.timeout, 5.0),
            )
            return data
        if path == "/v1/prompts/text" and target.get("sid"):
            _, data = self._request(
                "POST",
                path,
                {"sid": str(target["sid"]), "text": title[:60], "translation": text[:400], "final": True, "clear_after_ms": 12000},
                timeout=max(self.timeout, 5.0),
            )
            return data
        return self.send_notification(title, text)

    def stop_native_capture(self, event: dict[str, Any]) -> dict[str, Any]:
        """Stop native assistant mic capture cleanly WITHOUT sending a reply (avoids triggering firmware next_round loop)."""
        target = event.get("replyTarget") or {}
        wake_id = str(target.get("wakeID") or event.get("roundID") or "").strip()
        if not wake_id:
            return {"stopped": False, "reason": "missing_wake_id"}
        _, data = self._request("POST", "/v1/assistant/native/stop", {"wakeID": wake_id}, timeout=max(self.timeout, 5.0))
        return {"stopped": True, "response": data}

    # --- OpenRayneo Android (:8767) -> Mac PhoneReplica record sync & derived write-back ---

    def get_records_sync_status(self) -> dict[str, Any]:
        _, data = self._request("GET", "/v1/records/sync")
        return data

    def query_records(
        self,
        *,
        from_ms: int | None = None,
        to_ms: int | None = None,
        record_id: str | None = None,
        text: str | None = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {}
        if from_ms is not None:
            body["from"] = int(from_ms)
        if to_ms is not None:
            body["to"] = int(to_ms)
        if record_id:
            body["recordId"] = record_id
        if text:
            body["text"] = text
        _, data = self._request("POST", "/v1/records/query", body)
        return data

    def post_record_derived(
        self,
        *,
        record_id: str,
        source_revision: int,
        kind: str,
        text: str,
        tags: list[str] | None = None,
        agent: str = "rayneo-hub",
        derived_id: str | None = None,
        revision: int | None = None,
    ) -> dict[str, Any]:
        """Write triage/execution results back to OpenRayneo Android phone timeline (queued if offline)."""
        payload: dict[str, Any] = {
            "recordId": record_id,
            "sourceRevision": int(source_revision),
            "kind": kind if kind in {"analysis", "note", "tags"} else "analysis",
            "text": text[:1200],
            "agent": agent,
        }
        if tags:
            payload["tags"] = tags[:8]
        if derived_id:
            payload["id"] = derived_id
        if revision is not None:
            payload["revision"] = int(revision)
        _, data = self._request("POST", "/v1/records/derived", payload)
        return data
