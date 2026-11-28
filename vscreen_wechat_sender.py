"""Guarded WeChat message sender driven by Agent-VScreen 2.0.0 (Android background virtual display).

Safety parity with poki_wechat_sender.py:
  1. Hard allowlist (~/.config/rayneo-hub/wechat-allowlist.txt; default only 文件传输助手).
  2. Global per-device exclusive fcntl.flock lock (never interleaves concurrent sends).
  3. Respects user's main screen: APP_IN_USE aborts cleanly without stealing WeChat from foreground.
  4. Double verification (activity == ChattingUI AND exact header title at y < 140) before dry-run exit AND right before Send.
  5. Wall-clock total_deadline_s enforced right before Send + signed audit screenshot + guaranteed `done` cleanup in finally.
"""
from __future__ import annotations

import argparse
from datetime import datetime
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import subprocess
import sys
import time
from typing import Any, Callable
import urllib.error
import urllib.parse
import urllib.request
import uuid

from openrayneo_client import DEFAULT_ENV_FILE, OpenRayneoClient
from poki_wechat_sender import (
    DEFAULT_ALLOWLIST_FILE,
    DEFAULT_AUDIT_DIR,
    DEFAULT_LOCK_DIR,
    GuardrailAbort,
    _exclusive_device_lock,
    _matches_target_title,
    load_allowlist,
)

DEFAULT_VSCREEN_ENV_FILE = Path.home() / ".config" / "agent-vscreen" / "env"
DEFAULT_VSCREEN_WAKE_SCRIPT = Path.home() / ".local" / "bin" / "vscreen-device-screen.sh"
DEFAULT_VSCREEN_URL = "http://127.0.0.1:18765"
DEFAULT_VSCREEN_DEVICE_MODEL = ""
WECHAT_ANDROID_PKG = "com.tencent.mm"


def _parse_kv_env(path: Path) -> dict[str, str]:
    out: dict[str, str] = {}
    if not path.is_file():
        return out
    try:
        for raw in path.read_text(encoding="utf-8").splitlines():
            line = raw.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            out[k.strip()] = v.strip().strip('"').strip("'")
    except OSError:
        return out
    return out


def _escape_vscreen_quoted(text: str) -> str:
    """Escape message/search text for Agent-VScreen `type "..."` single-step command."""
    cleaned = re.sub(r"[\r\n]+", " ", str(text or "")).strip()
    return cleaned.replace("\\", "\\\\").replace('"', '\\"')


def _resolve_wake_script(wake_script: Path | str | None = None) -> Path | None:
    """Resolve optional executable device wake/sleep hook (configured via VSCREEN_WAKE_SCRIPT)."""
    if wake_script is not None:
        raw = str(wake_script).strip()
        if not raw:
            return None
        cand = Path(raw).expanduser()
        return cand if (cand.is_file() and os.access(cand, os.X_OK)) else None

    for raw in (
        os.environ.get("VSCREEN_WAKE_SCRIPT", ""),
        _parse_kv_env(DEFAULT_ENV_FILE).get("VSCREEN_WAKE_SCRIPT", ""),
        _parse_kv_env(DEFAULT_VSCREEN_ENV_FILE).get("VSCREEN_WAKE_SCRIPT", ""),
    ):
        s = str(raw or "").strip()
        if s:
            if s.lower() in ("0", "false", "off", "none", "disabled"):
                return None
            cand = Path(s).expanduser()
            return cand if (cand.is_file() and os.access(cand, os.X_OK)) else None

    if DEFAULT_VSCREEN_WAKE_SCRIPT.is_file() and os.access(DEFAULT_VSCREEN_WAKE_SCRIPT, os.X_OK):
        return DEFAULT_VSCREEN_WAKE_SCRIPT
    return None


def _run_screen_power_script(
    script_path: Path,
    action: str,
    *,
    runner: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
    timeout_s: float = 25.0,
) -> tuple[bool, str]:
    """Invoke the user's sanctioned screen power script (`status` / `on` / `off`)."""
    try:
        proc = runner(
            [str(script_path), action],
            capture_output=True,
            text=True,
            timeout=timeout_s,
        )
        out = ((proc.stdout or "") + " " + (proc.stderr or "")).strip()
        return proc.returncode == 0, out[:200]
    except Exception as exc:
        return False, f"script_error:{exc}"


def _ensure_opd_adb_forward(
    *,
    local_port: int = 18765,
    target_model: str = DEFAULT_VSCREEN_DEVICE_MODEL,
    runner: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
) -> tuple[bool, str]:
    """Safely re-establish `adb forward` ONLY for the configured Android target_model (never touches other attached devices)."""
    try:
        proc = runner(["adb", "devices", "-l"], capture_output=True, text=True, timeout=5)
    except Exception as exc:
        return False, f"adb_unavailable:{exc}"
    if proc.returncode != 0:
        return False, f"adb_rc={proc.returncode}"

    all_devices: list[tuple[int, str]] = []
    candidates: list[tuple[int, str]] = []
    want_model = (target_model or "").strip()
    for line in (proc.stdout or "").splitlines():
        s = line.strip()
        if not s or s.startswith("List of devices"):
            continue
        parts = s.split()
        if len(parts) < 2 or parts[1] != "device":
            continue
        serial = parts[0]
        # Prefer direct USB transport over Wi-Fi serial when both are present
        prio = 0 if ":" not in serial else 1
        all_devices.append((prio, serial))
        if want_model and f"model:{want_model}" not in s:
            continue
        candidates.append((prio, serial))

    if not want_model:
        unique_models = len({serial.split(":")[0] for _, serial in all_devices})
        if unique_models > 1:
            return False, "ambiguous_adb_devices_set_VSCREEN_DEVICE_MODEL"
    if not candidates:
        return False, f"no_adb_device_for_{want_model or 'vscreen'}"
    candidates.sort()
    serial = candidates[0][1]
    try:
        fwd = runner(
            ["adb", "-s", serial, "forward", f"tcp:{local_port}", f"tcp:{local_port}"],
            capture_output=True,
            text=True,
            timeout=5,
        )
        return fwd.returncode == 0, serial
    except Exception as exc:
        return False, f"adb_forward_error:{exc}"


class VScreenClient:
    """Pure-stdlib signed HTTP client for Agent-VScreen 2.0.0 (`/v2/run`, `/v2/ping`, `/v2/shot/...`)."""

    def __init__(
        self,
        *,
        env_file: Path = DEFAULT_VSCREEN_ENV_FILE,
        base_url: str | None = None,
        token: str | None = None,
        session: str = "rayneo-hub",
        target_model: str = DEFAULT_VSCREEN_DEVICE_MODEL,
    ) -> None:
        cfg = _parse_kv_env(env_file)
        hub_cfg = _parse_kv_env(DEFAULT_ENV_FILE)
        self.base_url = (base_url or os.environ.get("VSCREEN_URL") or hub_cfg.get("VSCREEN_URL") or cfg.get("VSCREEN_URL") or DEFAULT_VSCREEN_URL).rstrip("/")
        self._token = (token or os.environ.get("VSCREEN_TOKEN") or hub_cfg.get("VSCREEN_TOKEN") or cfg.get("VSCREEN_TOKEN") or "").strip()
        self.session = re.sub(r"[^A-Za-z0-9_.:-]", "_", session or "rayneo-hub")
        self.target_model = (
            target_model
            or os.environ.get("VSCREEN_DEVICE_MODEL")
            or hub_cfg.get("VSCREEN_DEVICE_MODEL")
            or cfg.get("VSCREEN_DEVICE_MODEL")
            or DEFAULT_VSCREEN_DEVICE_MODEL
        ).strip()
        if not self._token:
            raise GuardrailAbort(f"VSCREEN_TOKEN missing (expected in {env_file})")
        if self._token.startswith("avs_") and self._token.count("_") >= 2:
            _, self.kid, secret = self._token.split("_", 2)
        else:
            self.kid, secret = "main", self._token
        self._key_hash = hashlib.sha256(secret.encode("utf-8")).hexdigest()

    def _opener(self) -> urllib.request.OpenerDirector:
        if self.base_url.startswith(("http://127.0.0.1:", "http://localhost:", "http://[::1]:")):
            return urllib.request.build_opener(urllib.request.ProxyHandler({}))
        return urllib.request.build_opener()

    def _sign_headers(self, method: str, target: str, body_bytes: bytes) -> tuple[dict[str, str], str]:
        ts = str(int(time.time()))
        nonce = secrets.token_hex(12)
        bh = hashlib.sha256(body_bytes).hexdigest()
        sig = hashlib.sha256(
            f"{self._key_hash}\n{ts}\n{nonce}\n{method}\n{target}\n{bh}\n{self._key_hash}".encode("utf-8")
        ).hexdigest()
        headers = {
            "X-VScreen-Client": "rayneo-hub",
            "X-VScreen-Key": self.kid,
            "X-VScreen-Time": ts,
            "X-VScreen-Nonce": nonce,
            "X-VScreen-Sign": sig,
        }
        return headers, nonce

    def _verify_proof(self, nonce: str, raw_body: bytes, proof_header: str) -> None:
        want = hashlib.sha256(
            f"{self._key_hash}\n{nonce}\nresp\n{hashlib.sha256(raw_body).hexdigest()}\n{self._key_hash}".encode("utf-8")
        ).hexdigest()
        if proof_header != want:
            raise GuardrailAbort("Agent-VScreen response X-VScreen-Proof verification failed")

    def ping(self, *, timeout_s: float = 3.0) -> dict[str, Any]:
        req = urllib.request.Request(f"{self.base_url}/v2/ping", method="GET")
        with self._opener().open(req, timeout=timeout_s) as resp:
            return json.loads(resp.read().decode("utf-8"))

    def ensure_ready(self) -> dict[str, Any]:
        try:
            info = self.ping(timeout_s=2.5)
        except urllib.error.HTTPError as exc:
            err_body = exc.read().decode("utf-8", errors="replace")[:240]
            if exc.code == 503:
                raise GuardrailAbort(
                    f"Agent-VScreen NOT_READY (HTTP 503, 平板可能已熄屏休眠或后台被冻结, aborted before send): {err_body}"
                ) from exc
            raise GuardrailAbort(
                f"Agent-VScreen HTTP {exc.code} on /v2/ping (aborted before send): {err_body}"
            ) from exc
        except Exception:
            # If loopback, try healing `adb forward tcp:<port>` ONLY on the configured Android target_model
            parsed = urllib.parse.urlparse(self.base_url)
            if parsed.hostname in ("127.0.0.1", "localhost") and parsed.port:
                healed, detail = _ensure_opd_adb_forward(local_port=int(parsed.port), target_model=self.target_model)
                if not healed:
                    raise GuardrailAbort(
                        f"Agent-VScreen unreachable at {self.base_url} and ADB forward auto-heal failed ({detail}, aborted before send)"
                    )
                try:
                    info = self.ping(timeout_s=3.0)
                except urllib.error.HTTPError as exc2:
                    err_body2 = exc2.read().decode("utf-8", errors="replace")[:240]
                    raise GuardrailAbort(
                        f"Agent-VScreen NOT_READY after ADB forward (HTTP {exc2.code}, aborted before send): {err_body2}"
                    ) from exc2
                except Exception as exc2:
                    raise GuardrailAbort(
                        f"Agent-VScreen still unreachable after ADB forward ({detail}, aborted before send): {exc2}"
                    ) from exc2
            else:
                raise GuardrailAbort(f"Agent-VScreen unreachable at {self.base_url} (aborted before send)")

        if info.get("app") != "agent-vscreen":
            raise GuardrailAbort(f"Unexpected service on {self.base_url} (aborted before send): {info}")
        if not info.get("ready"):
            raise GuardrailAbort(f"Agent-VScreen not ready (blocking={info.get('blocking')}, aborted before send)")
        return info

    def run(self, args: list[str], *, timeout_s: float = 35.0) -> dict[str, Any]:
        rid = f"rh-{int(time.time())}-{secrets.token_hex(4)}"
        payload = {"args": args, "session": self.session, "request_id": rid}
        body_bytes = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        target = "/v2/run"
        headers, nonce = self._sign_headers("POST", target, body_bytes)
        headers["Content-Type"] = "application/json"
        headers["Accept"] = "application/json"
        req = urllib.request.Request(f"{self.base_url}{target}", data=body_bytes, headers=headers, method="POST")
        try:
            with self._opener().open(req, timeout=timeout_s) as resp:
                raw = resp.read()
                if resp.status == 200:
                    self._verify_proof(nonce, raw, resp.headers.get("X-VScreen-Proof", ""))
                return json.loads(raw.decode("utf-8"))
        except urllib.error.HTTPError as exc:
            err_body = exc.read().decode("utf-8", errors="replace")[:240]
            raise GuardrailAbort(f"Agent-VScreen HTTP {exc.code}: {err_body}") from exc
        except GuardrailAbort:
            raise
        except Exception as exc:
            raise GuardrailAbort(f"Agent-VScreen request failed ({args[:2]}): {exc}") from exc

    def download_screenshot(self, image_url: str, dest: Path, *, timeout_s: float = 15.0) -> bool:
        if not image_url:
            return False
        parsed = urllib.parse.urlparse(image_url)
        target = parsed.path + (f"?{parsed.query}" if parsed.query else "")
        if not target.startswith("/v2/shot/"):
            return False
        headers, nonce = self._sign_headers("GET", target, b"")
        req = urllib.request.Request(f"{self.base_url}{target}", headers=headers, method="GET")
        try:
            with self._opener().open(req, timeout=timeout_s) as resp:
                raw = resp.read()
                if resp.status != 200 or not raw:
                    return False
                self._verify_proof(nonce, raw, resp.headers.get("X-VScreen-Proof", ""))
                dest.parent.mkdir(parents=True, exist_ok=True)
                dest.write_bytes(raw)
                return True
        except Exception:
            return False


_SPOTS_SOLID_BLOB_RE = re.compile(
    r"^S\d+\s+blob\s+#([0-9A-Fa-f]{6})\s+\((\d+),(\d+)\)\s+(\d+)x(\d+)",
    re.MULTILINE,
)


def _parse_wechat_green_send_spot(spots_text: str, width: int, height: int) -> tuple[int, int] | None:
    """Detect WeChat's live green '发送' pill (#07C160 / #18C56B) from `vscreen spots` output.

    Why this exists: Agent-VScreen 2.0.0 caches full-screen OCR when <~2% of pixels change
    (which happens on the 1680x2520 virtual display when pasting short text without opening an IME).
    `vscreen spots` reads the live framebuffer directly with zero OCR cache (~150ms).
    We strictly filter for WeChat brand emerald green (R<=80, G>=145, G-R>=95, G-B>=35) in the
    right-edge Send-button column (x >= 0.84*W, y >= 0.35*H) and pill geometry (70..260 x 40..140),
    which excludes sent chat bubbles (#95EC69 has R=149) and empty grey '+' icons.
    """
    candidates: list[tuple[int, int]] = []
    min_x = int(width * 0.84)
    min_y = int(height * 0.35)
    for m in _SPOTS_SOLID_BLOB_RE.finditer(spots_text or ""):
        hex_rgb, xs, ys, bws, bhs = m.groups()
        r = int(hex_rgb[0:2], 16)
        g = int(hex_rgb[2:4], 16)
        b = int(hex_rgb[4:6], 16)
        x, y, bw, bh = int(xs), int(ys), int(bws), int(bhs)
        if (
            r <= 80
            and g >= 145
            and (g - r) >= 95
            and (g - b) >= 35
            and 70 <= bw <= 260
            and 40 <= bh <= 140
            and x >= min_x
            and y >= min_y
        ):
            candidates.append((x, y))
    if not candidates:
        return None
    # Input bar is always the lowest matching pill
    return max(candidates, key=lambda p: p[1])


def _probe_green_send_spot(client: VScreenClient, width: int, height: int) -> tuple[int, int] | None:
    """Query live uncached framebuffer color spots in WeChat's Send-button column."""
    region = f"{int(width * 0.84)},{int(height * 0.35)},{width},{height}"
    res = client.run(["spots", region])
    if not res.get("ok"):
        return None
    return _parse_wechat_green_send_spot(str(res.get("text") or ""), width, height)


def _find_send_button(
    client: VScreenClient,
    screen: dict[str, Any],
    *,
    allow_spots_fallback: bool = True,
) -> tuple[int, int, str] | None:
    """Find WeChat's '发送' button via OCR first, falling back to live uncached `spots` green pill."""
    pw, ph = _screen_dims(screen)
    ocr_btns = [
        e
        for e in _screen_elements(screen)
        if str(e.get("text") or "").strip() == "发送"
        and int(e.get("y") or 0) > int(ph * 0.35)
        and int(e.get("x") or 0) > int(pw * 0.65)
    ]
    if ocr_btns:
        return int(ocr_btns[-1]["x"]), int(ocr_btns[-1]["y"]), "ocr"
    if allow_spots_fallback:
        spot = _probe_green_send_spot(client, pw, ph)
        if spot is not None:
            return spot[0], spot[1], "spots_green_pill"
    return None


def _screen_dims(screen: dict[str, Any]) -> tuple[int, int]:
    return int(screen.get("width") or 1680), int(screen.get("height") or 2520)


def _screen_elements(screen: dict[str, Any]) -> list[dict[str, Any]]:
    els = screen.get("elements") or []
    return [e for e in els if isinstance(e, dict)]


def _is_launcher_list(screen: dict[str, Any]) -> bool:
    act = str(screen.get("activity") or "")
    if act.endswith("LauncherUI"):
        return True
    texts = {str(e.get("text") or "").strip() for e in _screen_elements(screen)}
    return {"通讯录", "发现", "我"}.issubset(texts)


def _is_fts_search(screen: dict[str, Any]) -> bool:
    act = str(screen.get("activity") or "")
    if "FTSMainUI" in act or "FTS" in act:
        return True
    for e in _screen_elements(screen)[:8]:
        if "搜索本地或网络结果" in str(e.get("text") or ""):
            return True
    return False


def assert_vscreen_chat_header_matches(target_chat: str, screen: dict[str, Any]) -> None:
    """Ironclad Android WeChat header verification: MUST be in ChattingUI AND exact title in top bar."""
    act = str(screen.get("activity") or "")
    w, h = _screen_dims(screen)
    els = _screen_elements(screen)
    top_limit = max(140, int(h * 0.08))

    if _is_launcher_list(screen):
        raise GuardrailAbort(f"Still on WeChat main list ({act}); not inside chat {target_chat!r}")
    if _is_fts_search(screen):
        raise GuardrailAbort(f"Still on WeChat search overlay ({act}); not inside chat {target_chat!r}")
    if act and "ChattingUI" not in act:
        raise GuardrailAbort(f"Unexpected Android activity {act!r}; expected ChattingUI for {target_chat!r}")

    header_texts = [
        str(e.get("text") or "").strip()
        for e in els
        if int(e.get("y") or 9999) <= top_limit and str(e.get("text") or "").strip()
    ]
    if any(_matches_target_title(t, target_chat) for t in header_texts):
        return
    raise GuardrailAbort(
        f"VScreen chat header verification failed: expected {target_chat!r} at y<={top_limit}, saw {header_texts!r}"
    )


def _back_to_launcher(client: VScreenClient, screen: dict[str, Any], trace: dict[str, Any]) -> dict[str, Any]:
    cur = screen
    for _ in range(4):
        if _is_launcher_list(cur) or _is_fts_search(cur):
            return cur
        res = client.run(["act", "key back", "--full"])
        trace["steps"].append({"step": "key_back", "ok": res.get("ok"), "code": res.get("code")})
        cur = res.get("screen") or {}
        act = str(cur.get("activity") or "")
        # If key back exited WeChat entirely, relaunch cleanly
        if act and not act.startswith(WECHAT_ANDROID_PKG):
            r_re = client.run(["launch", WECHAT_ANDROID_PKG])
            trace["steps"].append({"step": "relaunch_after_back", "ok": r_re.get("ok"), "code": r_re.get("code")})
            cur = r_re.get("screen") or {}
            break
    return cur


def _open_target_chat_vscreen(
    client: VScreenClient,
    target: str,
    screen: dict[str, Any],
    trace: dict[str, Any],
    pause: Callable[[float], None],
) -> dict[str, Any]:
    """Open exact target chat on Android WeChat via direct list hit or FTSMainUI search."""
    cur = _back_to_launcher(client, screen, trace)
    if not (_is_launcher_list(cur) or _is_fts_search(cur)):
        raise GuardrailAbort(
            f"Failed to return to WeChat list/search before opening {target!r} (activity={cur.get('activity')!r})"
        )

    w, h = _screen_dims(cur)
    els = _screen_elements(cur)

    # 1. Fast path: if target is already visible on LauncherUI chat list (strictly below header & above bottom tabs)
    if _is_launcher_list(cur):
        direct_hits = [
            e
            for e in els
            if _matches_target_title(str(e.get("text") or "").strip(), target)
            and 170 < int(e.get("y") or 0) < (h - 160)
        ]
        if direct_hits:
            hx, hy = int(direct_hits[0]["x"]), int(direct_hits[0]["y"])
            r_tap = client.run(["act", f"tap {hx} {hy} until change", "--full"])
            trace["steps"].append({"step": "tap_visible_chat", "x": hx, "y": hy, "ok": r_tap.get("ok")})
            pause(0.6)
            return r_tap.get("screen") or {}

        # 2. Search path: locate Search icon to the left of top-right '+' ('十') icon on LauncherUI
        plus_btns = [
            e
            for e in els
            if str(e.get("text") or "").strip() in ("十", "+", "＋") and int(e.get("y") or 9999) < 120
        ]
        if plus_btns:
            sx = max(100, int(plus_btns[0]["x"]) - int(w * 0.08))
            sy = int(plus_btns[0]["y"])
        else:
            sx, sy = int(w * 0.872), 58
        r_search = client.run(["act", f"tap {sx} {sy} until change", "--full"])
        trace["steps"].append({"step": "open_search_icon", "x": sx, "y": sy, "ok": r_search.get("ok")})
        cur = r_search.get("screen") or {}
        if not _is_fts_search(cur):
            raise GuardrailAbort(
                f"Failed to open WeChat FTSMainUI search screen (got activity={cur.get('activity')!r})"
            )

    # 3. Focus search EditText on FTSMainUI, clear stale text, then combined `tap; type` so VScreen gets `tappedAt`
    w, h = _screen_dims(cur)
    s_els = _screen_elements(cur)
    box = [e for e in s_els if "搜索" in str(e.get("text") or "") and int(e.get("y") or 9999) < 200]
    bx, by = (int(box[0]["x"]), int(box[0]["y"])) if box else (int(w * 0.35), 79)
    esc_target = _escape_vscreen_quoted(target)
    r_type = client.run(["act", f'tap {bx} {by}; key ctrl+a; key del; tap {bx} {by}; type "{esc_target}"', "--full"])
    trace["steps"].append({"step": "type_search_target", "x": bx, "y": by, "ok": r_type.get("ok"), "code": r_type.get("code")})
    if not r_type.get("ok"):
        raise GuardrailAbort(f"Failed typing target into WeChat search box: {r_type.get('code')}")
    # Use an explicit wait step rather than bare `act --full` (bare `act --full` replays cached frame)
    r_ref = client.run(["act", "wait 0.8s", "--full"])
    s_screen = r_ref.get("screen") or {}
    s_items = _screen_elements(s_screen)
    # Match strictly below the search bar (y > 150) and in the upper-middle results region
    hits = [
        e
        for e in s_items
        if _matches_target_title(str(e.get("text") or "").strip(), target)
        and 150 < int(e.get("y") or 0) < int(h * 0.70)
    ]
    if not hits:
        raise GuardrailAbort(f"Target {target!r} not found in WeChat search results (aborted before opening any chat)")
    hx, hy = int(hits[0]["x"]), int(hits[0]["y"])
    r_open = client.run(["act", f"tap {hx} {hy} until change", "--full"])
    trace["steps"].append({"step": "tap_search_result", "x": hx, "y": hy, "ok": r_open.get("ok")})
    pause(0.6)
    return r_open.get("screen") or {}


def send_wechat_via_vscreen(
    *,
    device: str = "vscreen:default",
    target_chat: str,
    message: str,
    vscreen_client: VScreenClient | None = None,
    allowlist_path: Path = DEFAULT_ALLOWLIST_FILE,
    audit_dir: Path = DEFAULT_AUDIT_DIR,
    lock_dir: Path = DEFAULT_LOCK_DIR,
    dry_run: bool = False,
    glasses_client: OpenRayneoClient | None = None,
    settle_s: float = 0.4,
    total_deadline_s: float = 75.0,
    wake_script: Path | str | None = None,
    wake_runner: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
) -> dict[str, Any]:
    """Send a guarded WeChat message on an Android device's invisible background virtual display."""
    target = target_chat.strip()
    body = message.strip()
    if not target or not body:
        raise GuardrailAbort("target_chat and message must be non-empty")

    allowlist = load_allowlist(allowlist_path)
    if target not in allowlist:
        raise GuardrailAbort(
            f"Target {target!r} is NOT in allowlist ({sorted(allowlist)}). "
            f"Add it explicitly to {allowlist_path} before sending."
        )

    def pause(mult: float = 1.0) -> None:
        if settle_s > 0:
            time.sleep(settle_s * mult)

    client = vscreen_client or VScreenClient()
    audit_dir.mkdir(parents=True, exist_ok=True)
    canonical_device = (device or "vscreen:default").strip().lower()
    resolved_wake_script = _resolve_wake_script(wake_script)

    with _exclusive_device_lock(canonical_device, lock_dir):
        started_at = time.monotonic()
        ts = datetime.now().strftime("%Y%m%d-%H%M%S")
        trace: dict[str, Any] = {
            "timestamp": ts,
            "backend": "agent_vscreen",
            "device": device,
            "target_chat": target,
            "message_len": len(body),
            "dry_run": dry_run,
            "steps": [],
        }

        launched_screen = False
        woke_for_send = False
        try:
            try:
                ping_info = client.ensure_ready()
            except GuardrailAbort as exc:
                err_text = str(exc)
                is_sleep_503 = "HTTP 503" in err_text or "NOT_READY" in err_text
                is_unreachable = "unreachable" in err_text or "no_adb_device_for_" in err_text
                if resolved_wake_script is None or not (is_sleep_503 or is_unreachable):
                    raise

                need_wake = is_sleep_503
                if is_unreachable and not is_sleep_503:
                    # First heal mDNS + adb forward without toggling screen power
                    st_ok, st_out = _run_screen_power_script(
                        resolved_wake_script, "status", runner=wake_runner, timeout_s=20.0
                    )
                    trace["steps"].append({"step": "auto_heal_adb_status", "ok": st_ok, "detail": st_out[:120]})
                    if "wakefulness=Asleep" in st_out or "wakefulness=Dozing" in st_out:
                        need_wake = True
                    elif st_ok:
                        try:
                            ping_info = client.ensure_ready()
                            need_wake = False
                        except GuardrailAbort as exc_after_heal:
                            if "HTTP 503" in str(exc_after_heal) or "NOT_READY" in str(exc_after_heal):
                                need_wake = True
                            else:
                                raise
                    else:
                        raise

                if need_wake:
                    wake_ok, wake_detail = _run_screen_power_script(
                        resolved_wake_script, "on", runner=wake_runner, timeout_s=25.0
                    )
                    trace["steps"].append({"step": "auto_wake_device", "ok": wake_ok, "detail": wake_detail[:120]})
                    if not wake_ok:
                        raise GuardrailAbort(
                            f"Agent-VScreen NOT_READY and auto-wake script failed ({wake_detail}, aborted before send)"
                        ) from exc
                    woke_for_send = True
                    ping_info = None
                    last_wake_err: Exception | None = None
                    for _ in range(4):
                        if settle_s > 0:
                            time.sleep(2.0)
                        try:
                            ping_info = client.ensure_ready()
                            last_wake_err = None
                            break
                        except GuardrailAbort as exc2:
                            last_wake_err = exc2
                    if ping_info is None:
                        raise GuardrailAbort(
                            f"Auto-woke tablet but Agent-VScreen stayed NOT_READY (aborted before send): {last_wake_err}"
                        ) from last_wake_err

            trace["vscreen_version"] = ping_info.get("version")
            r_launch = client.run(["launch", WECHAT_ANDROID_PKG])
            busy_wait_deadline = min(started_at + max(15.0, total_deadline_s * 0.5), time.monotonic() + 35.0)
            while not r_launch.get("ok") and str(r_launch.get("code") or "") == "BUSY" and time.monotonic() < busy_wait_deadline:
                time.sleep(3.0)
                r_launch = client.run(["launch", WECHAT_ANDROID_PKG])
            trace["steps"].append({"step": "launch_wechat", "ok": r_launch.get("ok"), "code": r_launch.get("code")})
            if not r_launch.get("ok"):
                code = str(r_launch.get("code") or "")
                if code == "APP_IN_USE":
                    raise GuardrailAbort(
                        "APP_IN_USE: 平板主屏正在使用微信，已自动礼让未抢屏，请稍后再发（aborted before send）"
                    )
                if code == "BUSY":
                    raise GuardrailAbort(
                        "BUSY: 平板虚拟副屏正被另一个任务占用超过35秒，已放弃本次发送（aborted before send）"
                    )
                raise GuardrailAbort(f"Agent-VScreen failed to launch WeChat ({code}, aborted before send): {r_launch.get('notes')}")
            launched_screen = True
            screen = r_launch.get("screen") or {}

            # Verify whether already inside exact target chat; otherwise navigate via list/search
            try:
                assert_vscreen_chat_header_matches(target, screen)
                trace["steps"].append({"step": "already_in_target_chat", "ok": True})
            except GuardrailAbort:
                screen = _open_target_chat_vscreen(client, target, screen, trace, pause)
                last_err: GuardrailAbort | None = None
                for attempt in range(3):
                    try:
                        assert_vscreen_chat_header_matches(target, screen)
                        last_err = None
                        break
                    except GuardrailAbort as exc:
                        last_err = exc
                        if attempt < 2:
                            screen = (client.run(["act", "wait 0.6s", "--full"])).get("screen") or {}
                if last_err is not None:
                    raise last_err
                trace["steps"].append({"step": "verify_header_after_open", "ok": True})

            if dry_run:
                trace["status"] = "dry_run_verified_header"
                trace["total_elapsed_ms"] = int((time.monotonic() - started_at) * 1000)
                return trace

            # Locate & focus bottom chat input box (switch off hold-to-talk voice mode if active)
            w, h = _screen_dims(screen)
            c_els = _screen_elements(screen)
            voice_hold = [
                e for e in c_els
                if "按住" in str(e.get("text") or "") and "说话" in str(e.get("text") or "") and int(e.get("y") or 0) > (h - 220)
            ]
            if voice_hold:
                vx, vy = 62, h - 68
                r_vk = client.run(["act", f"tap {vx} {vy}", "--full"])
                trace["steps"].append({"step": "switch_voice_to_keyboard", "x": vx, "y": vy, "ok": r_vk.get("ok")})
                screen = r_vk.get("screen") or screen
                c_els = _screen_elements(screen)

            input_boxes = [
                e for e in c_els
                if (
                    e.get("editable")
                    or e.get("input")
                    or "可按住" in str(e.get("text") or "")
                    or "转文字" in str(e.get("text") or "")
                )
                and int(e.get("y") or 0) > (h - 260)
            ]
            if input_boxes:
                ix, iy = int(input_boxes[0]["x"]), int(input_boxes[0]["y"])
            else:
                ix, iy = int(w * 0.47), h - 68
            # Tap inside the left third of the white EditText, away from center '可按住 转文字' hold-to-talk label
            tap_x = max(int(w * 0.22), min(ix, int(w * 0.32)))

            # Check BOTH OCR and live uncached `spots` green pill to detect stale draft before typing
            stale_draft = [
                e for e in c_els
                if int(w * 0.08) < int(e.get("x") or 0) < int(w * 0.80)
                and int(e.get("y") or 0) > (h - 140)
                and str(e.get("text") or "").strip() not in ("", "可按住 转文字", "按住 说话", "按住说话")
            ]
            pre_green_spot = _probe_green_send_spot(client, w, h)
            if stale_draft or pre_green_spot is not None:
                clear_x = int(w * 0.72)
                for clear_attempt, del_count in enumerate((30, 45), 1):
                    r_clear = client.run(
                        [
                            "act",
                            f"tap {clear_x} {iy}; key ctrl+a; key del; repeat {del_count} {{ key del }}; wait 0.3s",
                            "--full",
                        ]
                    )
                    trace["steps"].append(
                        {
                            "step": "clear_chat_input",
                            "attempt": clear_attempt,
                            "x": clear_x,
                            "y": iy,
                            "ok": r_clear.get("ok"),
                        }
                    )
                    if _probe_green_send_spot(client, w, h) is None:
                        break
                else:
                    raise GuardrailAbort(
                        "Stale draft in WeChat input box could not be cleared cleanly; aborted before send"
                    )

            esc_body = _escape_vscreen_quoted(body)
            r_type = client.run(["act", f'tap {tap_x} {iy}; wait 0.3s; type "{esc_body}"', "--full"])
            trace["steps"].append({"step": "type_message", "attempt": 1, "x": tap_x, "y": iy, "ok": r_type.get("ok"), "code": r_type.get("code")})
            if not r_type.get("ok"):
                raise GuardrailAbort(f"type_message aborted before send ({r_type.get('code')}): {r_type.get('notes')}")
            pre_screen = r_type.get("screen") or {}

            # Enforce total_deadline_s + SECOND header check strictly BEFORE clicking Send!
            if total_deadline_s > 0 and (time.monotonic() - started_at) > total_deadline_s:
                raise GuardrailAbort(f"VScreen total_deadline_s ({total_deadline_s:.0f}s) exceeded before send; aborted safely")

            assert_vscreen_chat_header_matches(target, pre_screen)
            send_found = _find_send_button(client, pre_screen, allow_spots_fallback=True)
            if send_found is None:
                # Input box is genuinely empty (neither OCR nor live green pill detected): safe to refocus & retry type ONCE
                r_retry = client.run(
                    ["act", f'tap {tap_x} {iy}; tap {tap_x} {iy}; wait 0.4s; type "{esc_body}"', "--full"]
                )
                trace["steps"].append(
                    {
                        "step": "type_message_retry",
                        "attempt": 2,
                        "x": tap_x,
                        "y": iy,
                        "ok": r_retry.get("ok"),
                        "code": r_retry.get("code"),
                    }
                )
                if not r_retry.get("ok"):
                    raise GuardrailAbort(
                        f"type_message retry aborted before send ({r_retry.get('code')}): {r_retry.get('notes')}"
                    )
                pre_screen = r_retry.get("screen") or pre_screen
                if total_deadline_s > 0 and (time.monotonic() - started_at) > total_deadline_s:
                    raise GuardrailAbort(
                        f"VScreen total_deadline_s ({total_deadline_s:.0f}s) exceeded before send; aborted safely"
                    )
                assert_vscreen_chat_header_matches(target, pre_screen)
                send_found = _find_send_button(client, pre_screen, allow_spots_fallback=True)
            if send_found is None:
                raise GuardrailAbort("Could not find '发送' button after typing message; aborted before send")

            sx, sy, send_via = send_found
            r_send = client.run(["act", f"tap {sx} {sy}", "--full"])
            trace["steps"].append(
                {
                    "step": "tap_send_button",
                    "x": sx,
                    "y": sy,
                    "via": send_via,
                    "ok": r_send.get("ok"),
                    "code": r_send.get("code"),
                }
            )
            if not r_send.get("ok"):
                raise GuardrailAbort(f"Send tap returned ok=False ({r_send.get('code')}); inspect device before retrying")

            # Use explicit wait step (never bare `act --full`) so the audit screenshot captures the sent bubble
            post_res = client.run(["act", "wait 0.8s", "--full"])
            post_screen = post_res.get("screen") or r_send.get("screen") or {}
            shot_url = str(post_screen.get("image") or "")
            shot_path = audit_dir / f"wechat-vscreen-{ts}-{uuid.uuid4().hex[:8]}.jpg"
            saved = client.download_screenshot(shot_url, shot_path)
            if saved:
                trace["audit_screenshot"] = str(shot_path)
            trace["status"] = "sent_and_audited"
            trace["total_elapsed_ms"] = int((time.monotonic() - started_at) * 1000)

            if glasses_client is not None:
                try:
                    glasses_client.send_notification("✓ 微信已代发(主号)", f"对象:{target[:14]}\n内容:{body[:36]}")
                    trace["glasses_receipt_sent"] = True
                except Exception as exc:
                    trace["glasses_receipt_error"] = str(exc)

            return trace
        finally:
            if launched_screen:
                try:
                    client.run(["done"], timeout_s=10.0)
                except Exception:
                    pass
            if woke_for_send and resolved_wake_script is not None:
                resleep_ok, resleep_detail = _run_screen_power_script(
                    resolved_wake_script, "off", runner=wake_runner, timeout_s=15.0
                )
                trace["auto_reslept"] = resleep_ok
                trace["steps"].append(
                    {"step": "auto_resleep_device", "ok": resleep_ok, "detail": resleep_detail[:120]}
                )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Guarded WeChat sender via Agent-VScreen 2.0.0 (Android virtual display)")
    parser.add_argument("--device", default="vscreen:default", help="Canonical lock device label")
    parser.add_argument("--target", required=True, help="Exact WeChat chat/group name (must be in allowlist)")
    parser.add_argument("--message", required=True, help="Message body to send")
    parser.add_argument("--dry-run", action="store_true", help="Only open & verify chat header without typing/sending")
    parser.add_argument("--notify-glasses", action="store_true", help="Push 1-line receipt to RayNeo iO after send")
    args = parser.parse_args(argv)

    glasses = OpenRayneoClient(env_file=DEFAULT_ENV_FILE) if args.notify_glasses else None
    result = send_wechat_via_vscreen(
        device=args.device,
        target_chat=args.target,
        message=args.message,
        dry_run=args.dry_run,
        glasses_client=glasses,
        settle_s=0.4,
    )
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
