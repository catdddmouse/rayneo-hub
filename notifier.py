"""Multi-channel notification & HUD adapter for RayNeo Hub (Android-first Route A + Desktop Route B).

Clean separation of concerns:
  1. PushChannel (one-way phone -> glasses notification mirroring):
     - ntfy (Android primary phone; supports native notification action buttons!)
     - Generic Webhook (Feishu / WeCom / custom HTTP POST)
     - Bark (optional iOS support)
     - OpenRayneo direct notification (only when Mac bridge is online)
     -> Truthful delivery reporting: ok=True ONLY if at least one channel returned HTTP 2xx / accepted.
  2. InteractionChannel (desktop direct glasses HUD & todos):
     - OpenRayneoBridge /v1/captions/* (clean text HUD, no mic popup) & /v1/todos
     -> In Route A (Bridge offline), show_hud_overlay() is a strict NO-OP so Mac hotkeys NEVER spam the phone!
"""
from __future__ import annotations

import json
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any

from openrayneo_client import DEFAULT_ENV_FILE, OpenRayneoClient, OpenRayneoError, get_config
from triage_engine import open_llm_url


def send_ntfy_push(
    ntfy_url: str,
    title: str,
    body: str,
    *,
    token: str = "",
    priority: int = 3,
    tags: list[str] | None = None,
    click_url: str = "",
    actions: list[dict[str, Any]] | None = None,
    timeout: float = 10.0,
) -> dict[str, Any]:
    """Push an Android/cross-platform notification via ntfy JSON API (supports UTF-8 titles & action buttons)."""
    raw_url = ntfy_url.strip().rstrip("/")
    if not raw_url:
        return {"sent": False, "reason": "empty_ntfy_url"}
    parsed = urllib.parse.urlsplit(raw_url)
    path_parts = [p for p in parsed.path.split("/") if p]
    if not parsed.scheme or not parsed.netloc or not path_parts:
        return {"sent": False, "reason": "invalid_ntfy_url"}

    topic = path_parts[-1]
    base_prefix = "/".join(path_parts[:-1])
    endpoint = f"{parsed.scheme}://{parsed.netloc}" + (f"/{base_prefix}" if base_prefix else "")

    payload: dict[str, Any] = {
        "topic": topic,
        "title": title[:80],
        "message": body[:360],
        "priority": max(1, min(5, int(priority))),
    }
    if tags:
        payload["tags"] = tags[:6]
    if click_url:
        payload["click"] = click_url
    if actions:
        payload["actions"] = actions[:3]

    headers = {"Content-Type": "application/json; charset=utf-8"}
    if token.strip():
        headers["Authorization"] = f"Bearer {token.strip()}"

    req = urllib.request.Request(
        endpoint,
        data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
        headers=headers,
        method="POST",
    )
    try:
        with open_llm_url(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
            try:
                data = json.loads(raw)
            except json.JSONDecodeError:
                data = {"raw": raw[:200]}
            ok = 200 <= resp.status < 300
            return {"sent": ok, "status": resp.status, "response": data}
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        if isinstance(exc, urllib.error.HTTPError):
            try:
                exc.close()
            except Exception:
                pass
        return {"sent": False, "error": f"{type(exc).__name__}: {exc}"}


def send_bark_push(
    bark_url: str,
    title: str,
    body: str,
    *,
    group: str = "RayNeoHub",
    level: str = "active",
    click_url: str = "",
    timeout: float = 10.0,
) -> dict[str, Any]:
    """Push an optional iOS notification via Bark (https://api.day.app/<key> or self-hosted)."""
    base = bark_url.strip().rstrip("/")
    if not base:
        return {"sent": False, "reason": "empty_bark_url"}
    parsed = urllib.parse.urlsplit(base)
    path_parts = [p for p in parsed.path.split("/") if p]
    if len(path_parts) == 1 and path_parts[0] != "push":
        endpoint = f"{parsed.scheme}://{parsed.netloc}/push"
        payload: dict[str, Any] = {
            "device_key": path_parts[0],
            "title": title[:64],
            "body": body[:280],
            "group": group,
            "level": level,
        }
    else:
        endpoint = base
        payload = {
            "title": title[:64],
            "body": body[:280],
            "group": group,
            "level": level,
        }
    if click_url:
        payload["url"] = click_url
    req = urllib.request.Request(
        endpoint,
        data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
        headers={"Content-Type": "application/json; charset=utf-8"},
        method="POST",
    )
    try:
        with open_llm_url(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
            try:
                data = json.loads(raw)
            except json.JSONDecodeError:
                data = {"raw": raw[:200]}
            api_ok = True
            if isinstance(data, dict) and "code" in data:
                api_ok = int(data["code"]) == 200
            ok = (200 <= resp.status < 300) and api_ok
            return {"sent": ok, "status": resp.status, "response": data}
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        if isinstance(exc, urllib.error.HTTPError):
            try:
                exc.close()
            except Exception:
                pass
        return {"sent": False, "error": f"{type(exc).__name__}: {exc}"}


def send_webhook_push(
    webhook_url: str,
    title: str,
    body: str,
    *,
    timeout: float = 10.0,
) -> dict[str, Any]:
    """Push notification to Feishu / WeCom / custom JSON webhook."""
    url = webhook_url.strip()
    if not url:
        return {"sent": False, "reason": "empty_webhook_url"}
    if "feishu.cn" in url or "larksuite.com" in url:
        payload: dict[str, Any] = {"msg_type": "text", "content": {"text": f"{title}\n{body}"}}
    else:
        payload = {"title": title[:80], "body": body[:400], "text": f"{title}\n{body}"}
    req = urllib.request.Request(
        url,
        data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
        headers={"Content-Type": "application/json; charset=utf-8"},
        method="POST",
    )
    try:
        with open_llm_url(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
            ok = 200 <= resp.status < 300
            try:
                data = json.loads(raw)
                if isinstance(data, dict) and "code" in data and int(data["code"]) != 0:
                    ok = False
                if isinstance(data, dict) and "StatusCode" in data and int(data["StatusCode"]) != 0:
                    ok = False
            except (json.JSONDecodeError, ValueError, TypeError):
                data = {"raw": raw[:200]}
            return {"sent": ok, "status": resp.status, "response": data}
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        if isinstance(exc, urllib.error.HTTPError):
            try:
                exc.close()
            except Exception:
                pass
        return {"sent": False, "error": f"{type(exc).__name__}: {exc}"}


class HubNotifier:
    """Unified adapter with explicit PushChannel vs direct InteractionChannel separation."""

    def __init__(
        self,
        *,
        env_file: Path = DEFAULT_ENV_FILE,
        ntfy_url: str | None = None,
        ntfy_token: str | None = None,
        bark_url: str | None = None,
        webhook_url: str | None = None,
        openrayneo: OpenRayneoClient | None = None,
        probe_openrayneo: bool = True,
        probe_ttl_s: float = 5.0,
    ) -> None:
        self.env_file = env_file
        self.ntfy_url = ntfy_url if ntfy_url is not None else get_config("NTFY_URL", "", env_file)
        self.ntfy_token = ntfy_token if ntfy_token is not None else get_config("NTFY_TOKEN", "", env_file)
        self.bark_url = bark_url if bark_url is not None else get_config("BARK_URL", "", env_file)
        self.webhook_url = webhook_url if webhook_url is not None else get_config("NOTIFY_WEBHOOK_URL", "", env_file)
        self._openrayneo = openrayneo
        self._probe_ttl_s = max(0.0, probe_ttl_s)
        self._openrayneo_online: bool | None = None
        self._last_probe_monotonic: float = 0.0
        if self._openrayneo is None and probe_openrayneo:
            try:
                self._openrayneo = OpenRayneoClient(env_file=env_file, timeout=1.5)
            except Exception:
                self._openrayneo = None

    def openrayneo_online(self, *, force: bool = False) -> bool:
        if self._openrayneo is None:
            return False
        now = time.monotonic()
        if not force and self._openrayneo_online is not None and (now - self._last_probe_monotonic) < self._probe_ttl_s:
            return self._openrayneo_online
        try:
            h = self._openrayneo.health()
            ok = bool(h.get("ok") and h.get("bleReady") and h.get("rfcommConnected"))
            self._openrayneo_online = ok
            self._last_probe_monotonic = now
            return ok
        except Exception:
            self._openrayneo_online = False
            self._last_probe_monotonic = now
            return False

    @property
    def active_channels(self) -> list[str]:
        ch: list[str] = []
        if self.ntfy_url:
            ch.append("ntfy")
        if self.bark_url:
            ch.append("bark")
        if self.webhook_url:
            ch.append("webhook")
        if self.openrayneo_online():
            ch.append("openrayneo")
        return ch

    @property
    def has_remote_push(self) -> bool:
        return bool(self.ntfy_url or self.bark_url or self.webhook_url)

    def send_remote_notification(
        self,
        title: str,
        body: str,
        app_name: str = "RayNeoHub",
        *,
        urgent: bool = False,
        click_url: str = "",
        actions: list[dict[str, Any]] | None = None,
        tags: list[str] | None = None,
    ) -> dict[str, Any]:
        """Deliver strictly to configured remote phone channels (ntfy / Bark / Webhook), even when Bridge is online."""
        results: dict[str, Any] = {}
        if self.ntfy_url:
            results["ntfy"] = send_ntfy_push(
                self.ntfy_url,
                title,
                body,
                token=self.ntfy_token,
                priority=4 if urgent else 3,
                tags=tags or (["warning"] if urgent else ["eyeglasses"]),
                click_url=click_url,
                actions=actions,
            )
        if self.bark_url:
            results["bark"] = send_bark_push(
                self.bark_url,
                title,
                body,
                group=app_name,
                level="timeSensitive" if urgent else "active",
                click_url=click_url,
            )
        if self.webhook_url:
            results["webhook"] = send_webhook_push(self.webhook_url, title, body)
        sent_channels = [name for name, r in results.items() if bool(r.get("sent"))]
        failed_channels = [name for name, r in results.items() if not bool(r.get("sent"))]
        return {
            "ok": bool(sent_channels),
            "sent_channels": sent_channels,
            "failed_channels": failed_channels,
            "channels": results,
        }

    def send_notification(
        self,
        title: str,
        body: str,
        app_name: str = "RayNeoHub",
        *,
        urgent: bool = False,
        click_url: str = "",
        actions: list[dict[str, Any]] | None = None,
        tags: list[str] | None = None,
    ) -> dict[str, Any]:
        """Deliver one-way push across configured channels. Returns ok=True ONLY if >=1 channel truly succeeded."""
        remote = self.send_remote_notification(
            title, body, app_name=app_name, urgent=urgent, click_url=click_url, actions=actions, tags=tags
        )
        results: dict[str, Any] = dict(remote["channels"])
        if self.openrayneo_online() and self._openrayneo is not None:
            try:
                resp = self._openrayneo.send_notification(title, body, app_name=app_name)
                results["openrayneo"] = {"sent": True, "response": resp}
            except OpenRayneoError as exc:
                results["openrayneo"] = {"sent": False, "error": str(exc)}

        sent_channels = [name for name, r in results.items() if bool(r.get("sent"))]
        failed_channels = [name for name, r in results.items() if not bool(r.get("sent"))]
        return {
            "ok": bool(sent_channels),
            "sent_channels": sent_channels,
            "failed_channels": failed_channels,
            "channels": results,
        }

    def show_hud_overlay(self, title: str, body: str, duration_s: float = 15.0) -> dict[str, Any]:
        """Desktop InteractionChannel HUD only: uses /v1/captions/* when Bridge is online; strict NO-OP in Route A."""
        if self.openrayneo_online() and self._openrayneo is not None:
            return self._openrayneo.show_hud_overlay(title, body, duration_s=duration_s)
        # Never fire phone push notifications on Mac focus/next cycling!
        return {"ok": False, "sent": False, "skipped": "no_direct_hud"}

    def open_teleprompter_reader(
        self,
        title: str,
        text: str,
        *,
        scroll_mode: int = 3,
        countdown: int = 0,
        did: str = "rayneo-hub-reader",
    ) -> dict[str, Any]:
        if self.openrayneo_online() and self._openrayneo is not None:
            return self._openrayneo.open_teleprompter_reader(
                title, text, scroll_mode=scroll_mode, countdown=countdown, did=did
            )
        return {"ok": False, "sent": False, "skipped": "no_direct_teleprompter"}

    def stop_teleprompter(self) -> dict[str, Any]:
        if self.openrayneo_online() and self._openrayneo is not None:
            return self._openrayneo.stop_teleprompter()
        return {"stopped": False}

    def add_todo(self, title: str, important: bool = False, *, request_id: str | None = None) -> dict[str, Any]:
        if self.openrayneo_online() and self._openrayneo is not None:
            try:
                return self._openrayneo.add_todo(title, important=important, request_id=request_id)
            except OpenRayneoError:
                pass
        return {}

    def delete_todo(self, event_id: str) -> dict[str, Any]:
        if self.openrayneo_online() and self._openrayneo is not None:
            try:
                return self._openrayneo.delete_todo(event_id)
            except OpenRayneoError:
                pass
        return {}
