"""Guarded WeChat message sender driven by Poki MCP (physical iPhone) + RayNeo iO receipt."""
from __future__ import annotations

import argparse
import fcntl
import hashlib
import json
import os
import re
import subprocess
import sys
import time
import uuid
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Iterator

from openrayneo_client import DEFAULT_ENV_FILE, OpenRayneoClient

DEFAULT_POKI_DIR = Path(__file__).resolve().parent / "vendor" / "poki-mcp"
DEFAULT_NODE24 = Path.home() / "Developer" / "toolchains" / "node-v24.22.3-darwin-arm64" / "bin" / "node"
DEFAULT_ALLOWLIST_FILE = Path.home() / ".config" / "rayneo-hub" / "wechat-allowlist.txt"
DEFAULT_AUDIT_DIR = Path.home() / ".local" / "share" / "rayneo-hub" / "audit"
DEFAULT_LOCK_DIR = Path.home() / ".local" / "share" / "rayneo-hub" / "locks"
WECHAT_BUNDLE_ID = "com.tencent.xin"
_UDID_LIKE_RE = re.compile(r"^(?:[0-9A-Fa-f]{8}-[0-9A-Fa-f]{16}|[0-9A-Fa-f]{40})$")


class GuardrailAbort(RuntimeError):
    """Raised whenever a hard safety check blocks message transmission."""


def _resolve_canonical_device_id(
    device: str,
    call_tool: Callable[[str, dict[str, Any]], Any],
) -> str:
    """Resolve human device name to canonical UDID when talking to Poki so name & UDID share ONE lock."""
    raw = device.strip()
    if _UDID_LIKE_RE.match(raw):
        return raw.upper()
    if isinstance(call_tool, PokiCLICaller) or callable(getattr(call_tool, "list_devices_supported", None)):
        try:
            listed = call_tool("list_devices", {})
            devs = listed.get("devices") if isinstance(listed, dict) else (listed if isinstance(listed, list) else [])
            matches: list[str] = []
            for d in devs or []:
                if not isinstance(d, dict):
                    continue
                udid = str(d.get("udid") or d.get("id") or "").strip()
                name = str(d.get("name") or "").strip()
                if udid and (raw.lower() == udid.lower() or raw.lower() == name.lower()):
                    matches.append(udid.upper())
            if len(matches) == 1:
                return matches[0]
        except Exception:
            pass
    return raw.lower()


@contextmanager
def _exclusive_device_lock(canonical_device: str, lock_dir: Path = DEFAULT_LOCK_DIR) -> Iterator[None]:
    """P0-1 fix: serialize all Poki UI navigation/verification/send/audit per physical iPhone in a fixed global lock dir."""
    lock_dir.mkdir(parents=True, exist_ok=True)
    digest = hashlib.sha1(canonical_device.strip().encode("utf-8")).hexdigest()[:16]
    lock_path = lock_dir / f".poki-device-{digest}.lock"
    with lock_path.open("a+", encoding="utf-8") as fh:
        fcntl.flock(fh.fileno(), fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(fh.fileno(), fcntl.LOCK_UN)


def load_allowlist(path: Path = DEFAULT_ALLOWLIST_FILE) -> set[str]:
    allowed = {"文件传输助手"}
    if path.exists():
        for raw in path.read_text(encoding="utf-8").splitlines():
            name = raw.strip()
            if name and not name.startswith("#"):
                allowed.add(name)
    return allowed


def extract_visible_texts(elements_payload: Any) -> list[str]:
    texts: list[str] = []
    if isinstance(elements_payload, str):
        return [line.strip() for line in elements_payload.splitlines() if line.strip()]
    if isinstance(elements_payload, dict):
        for key in ("elements", "items", "visible_text", "screen"):
            val = elements_payload.get(key)
            if isinstance(val, (list, dict)):
                texts.extend(extract_visible_texts(val))
        for key in ("text", "label", "title", "value", "name"):
            v = elements_payload.get(key)
            if isinstance(v, str) and v.strip():
                texts.append(v.strip())
    elif isinstance(elements_payload, list):
        for item in elements_payload:
            texts.extend(extract_visible_texts(item))
    return texts


def _element_tuples(elements_payload: Any) -> list[tuple[str, str, dict[str, Any]]]:
    if not isinstance(elements_payload, dict):
        return []
    out: list[tuple[str, str, dict[str, Any]]] = []
    for e in elements_payload.get("elements") or []:
        if isinstance(e, dict):
            text = str(e.get("text") or e.get("label") or "").strip()
            out.append((text, str(e.get("role") or e.get("type") or ""), e.get("frame") or {}))
    return out


def _center(frame: dict[str, Any]) -> tuple[int, int]:
    return int(frame.get("x", 0) + frame.get("width", 0) / 2), int(frame.get("y", 0) + frame.get("height", 0) / 2)


def _matches_target_title(cleaned: str, target_chat: str) -> bool:
    if cleaned == target_chat:
        return True
    for open_p, close_p in (("(", ")"), ("（", "）")):
        if cleaned.startswith(target_chat + open_p) and cleaned.endswith(close_p):
            if cleaned[len(target_chat) + 1 : -1].isdigit():
                return True
    return False


def assert_chat_header_matches(target_chat: str, elements_payload: Any) -> None:
    texts = extract_visible_texts(elements_payload)
    text_set = set(texts)
    if {"通讯录", "发现", "我"}.issubset(text_set) or ("微信" in texts[:3] and "搜索" in texts[:6]):
        raise GuardrailAbort(
            f"Still on WeChat main list (not inside chat {target_chat!r}); top texts={texts[:8]!r}"
        )
    if any("搜索本地或网络结果" in t for t in texts[:6]):
        raise GuardrailAbort(f"Still on WeChat search overlay (not inside chat {target_chat!r})")

    items = _element_tuples(elements_payload)
    has_frames = any(bool(f) for _, _, f in items)
    if has_frames:
        header_texts = [t for t, _, f in items if f.get("y", 999) < 115]
        if any(_matches_target_title(t, target_chat) for t in header_texts):
            return
        raise GuardrailAbort(
            f"Chat header verification failed: expected {target_chat!r} at y<115, saw {header_texts!r}"
        )

    for t in texts[:15]:
        if _matches_target_title(t.strip(), target_chat):
            return
    raise GuardrailAbort(
        f"Chat header verification failed: expected exact target {target_chat!r}, top visible texts={texts[:8]!r}"
    )


class PokiCLICaller:
    def __init__(self, poki_dir: Path = DEFAULT_POKI_DIR, node_bin: Path = DEFAULT_NODE24) -> None:
        self.poki_dir = poki_dir
        self.node_bin = node_bin if node_bin.exists() else Path("node")
        self.last_elapsed_ms: int = 0

    def __call__(self, tool: str, arguments: dict[str, Any]) -> Any:
        cmd = [str(self.node_bin), str(self.poki_dir / "bin" / "call.mjs"), tool, json.dumps(arguments, ensure_ascii=False)]
        env = dict(os.environ)
        env["PATH"] = f"{self.node_bin.parent}:{env.get('PATH', '')}"
        t0 = time.monotonic()
        proc = subprocess.run(cmd, cwd=str(self.poki_dir), env=env, capture_output=True, text=True, timeout=120)
        self.last_elapsed_ms = int((time.monotonic() - t0) * 1000)
        stdout = proc.stdout.strip()
        if proc.returncode != 0:
            raise GuardrailAbort(f"Poki tool {tool} failed (rc={proc.returncode}): {(proc.stderr or stdout)[:300]}")
        try:
            return json.loads(stdout)
        except json.JSONDecodeError:
            return {"raw_text": stdout}


_BACK_PREFIXES = ("<", "＜", "〈", "‹", "⟨", "❮", "《")
_BACK_EXACT = {"返回", *_BACK_PREFIXES}


def _is_wechat_list_or_search(items: list[tuple[str, str, dict[str, Any]]]) -> bool:
    texts = [t for t, _, _ in items]
    if any("搜索本地或网络结果" in t for t in texts[:6]):
        return True
    if {"通讯录", "发现"}.issubset(set(texts)):
        return True
    if any("搜索" in t and f.get("y", 999) < 180 for t, _, f in items):
        return True
    return False


def _back_to_wechat_list_ocr(
    device: str,
    target: str,
    elements: Any,
    call_tool: Callable[[str, dict[str, Any]], Any],
    trace: dict[str, Any],
    pause: Callable[[float], None],
) -> Any:
    cur = elements
    fallback_taps = 0
    for _ in range(4):
        items = _element_tuples(cur)
        texts = [t for t, _, _ in items]
        if any("搜索本地或网络结果" in t for t in texts[:6]):
            return cur
        if {"通讯录", "发现"}.issubset(set(texts)) or any("搜索" in t and f.get("y", 999) < 180 for t, _, f in items):
            wx_tabs = [(t, f) for t, _, f in items if t == "微信" and f.get("y", 0) > 700]
            if wx_tabs:
                cx, cy = _center(wx_tabs[0][1])
                res = call_tool("tap", {"device": device, "x": cx, "y": cy, "verify": False})
                trace["steps"].append({"step": "tap_wechat_tab", "x": cx, "y": cy, "result": res})
                pause(1.0)
                cur = call_tool("list_elements", {"device": device, "source": "ocr"})
            return cur
        back_btns = [
            (t, f)
            for t, _, f in items
            if (
                t in _BACK_EXACT
                or t.startswith(_BACK_PREFIXES)
                or (re.fullmatch(r"\d+\+?", t) and 45 <= f.get("y", 999) <= 95 and f.get("x", 999) < 75)
            )
            and f.get("y", 999) < 115
            and f.get("x", 999) < 90
        ]
        if back_btns:
            cx, cy = _center(back_btns[0][1])
            res = call_tool("tap", {"device": device, "x": cx, "y": cy, "verify": False})
            trace["steps"].append({"step": "back_out", "x": cx, "y": cy, "label": back_btns[0][0], "result": res})
            pause(1.0)
            cur = call_tool("list_elements", {"device": device, "source": "ocr"})
        elif fallback_taps < 2:
            fallback_taps += 1
            res = call_tool("tap", {"device": device, "x": 26, "y": 72, "verify": False})
            trace["steps"].append({"step": "back_out_fallback", "x": 26, "y": 72, "result": res})
            pause(1.0)
            cur = call_tool("list_elements", {"device": device, "source": "ocr"})
        else:
            break
    return cur


def send_wechat_guarded(
    *,
    device: str,
    target_chat: str,
    message: str,
    call_tool: Callable[[str, dict[str, Any]], Any],
    allowlist_path: Path = DEFAULT_ALLOWLIST_FILE,
    audit_dir: Path = DEFAULT_AUDIT_DIR,
    lock_dir: Path = DEFAULT_LOCK_DIR,
    dry_run: bool = False,
    glasses_client: OpenRayneoClient | None = None,
    settle_s: float = 0.0,
    total_deadline_s: float = 90.0,
) -> dict[str, Any]:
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

    audit_dir.mkdir(parents=True, exist_ok=True)
    canonical_device = _resolve_canonical_device_id(device, call_tool)
    with _exclusive_device_lock(canonical_device, lock_dir):
        return _send_wechat_guarded_locked(
            device=device,
            target=target,
            body=body,
            call_tool=call_tool,
            audit_dir=audit_dir,
            dry_run=dry_run,
            glasses_client=glasses_client,
            pause=pause,
            total_deadline_s=total_deadline_s,
        )


def _send_wechat_guarded_locked(
    *,
    device: str,
    target: str,
    body: str,
    call_tool: Callable[[str, dict[str, Any]], Any],
    audit_dir: Path,
    dry_run: bool,
    glasses_client: OpenRayneoClient | None,
    pause: Callable[[float], None],
    total_deadline_s: float = 90.0,
) -> dict[str, Any]:
    started_at = time.monotonic()
    ts = datetime.now().strftime("%Y%m%d-%H%M%S")
    trace: dict[str, Any] = {
        "timestamp": ts,
        "device": device,
        "target_chat": target,
        "message_len": len(body),
        "dry_run": dry_run,
        "steps": [],
        "timings_ms": [],
    }

    def timed_call(tool: str, arguments: dict[str, Any]) -> Any:
        t0 = time.monotonic()
        res = call_tool(tool, arguments)
        trace["timings_ms"].append({"tool": tool, "elapsed_ms": int((time.monotonic() - t0) * 1000)})
        return res

    # OCR-first check: if WeChat is ALREADY foreground (e.g. keyboard up), skip launch_app
    # because iOS 27 WeChat + WeType keyboard stalls Poki's Accessibility foreground verification.
    elements = timed_call("list_elements", {"device": device, "source": "ocr"})
    vis_texts = extract_visible_texts(elements)
    vis_set = set(vis_texts)
    el_tuples = _element_tuples(elements)
    already_in_wechat = (
        {"通讯录", "发现", "我"}.issubset(vis_set)
        or any(t == target or _matches_target_title(t, target) for t in vis_texts[:12])
        or any(("按住" in t and "说话" in t) or ("可按住" in t and "转文字" in t) for t in vis_texts)
        or any(t.startswith(_BACK_PREFIXES) and f.get("y", 999) < 115 and f.get("x", 999) < 90 for t, _, f in el_tuples)
        or ("发送" in vis_set and any("微信" in t or t == target for t in vis_texts[:12]))
    )
    if already_in_wechat:
        trace["steps"].append({"step": "launch_app", "skipped": "already_in_wechat_ocr"})
    else:
        try:
            launch_res = call_tool("launch_app", {"device": device, "bundle_id": WECHAT_BUNDLE_ID})
            trace["steps"].append({"step": "launch_app", "result": launch_res})
        except GuardrailAbort as exc:
            # Poki often launches WeChat cleanly ("launched": true) but times out on iOS AX verification
            if '"launched": true' in str(exc) or '"launched":true' in str(exc):
                trace["steps"].append({"step": "launch_app", "ax_timeout_ignored": True})
            else:
                raise
        pause(1.8)
        elements = call_tool("list_elements", {"device": device, "source": "ocr"})

    if not extract_visible_texts(elements):
        raise GuardrailAbort("iPhone returned empty OCR screen (likely locked or dark screen); unlock phone and retry")

    try:
        assert_chat_header_matches(target, elements)
        trace["steps"].append({"step": "already_in_target_chat", "ok": True})
    except GuardrailAbort:
        elements = _back_to_wechat_list_ocr(device, target, elements, call_tool, trace, pause)
        items = _element_tuples(elements)
        if not _is_wechat_list_or_search(items):
            raise GuardrailAbort(
                f"Failed to return to WeChat main list before searching {target!r}; top texts={[t for t, _, _ in items[:6]]!r}"
            )

        if not any("搜索本地或网络结果" in t for t, _, _ in items[:6]):
            direct_rows = [(t, f) for t, _, f in items if _matches_target_title(t, target) and 125 < f.get("y", 0) < 700]
            if direct_rows:
                cx, cy = _center(direct_rows[0][1])
                tap_res = call_tool("tap", {"device": device, "x": cx, "y": cy, "verify": False})
                trace["steps"].append({"step": "tap_visible_chat", "x": cx, "y": cy, "result": tap_res})
                pause(1.4)
            else:
                sb = [(t, f) for t, _, f in items if "搜索" in t and f.get("y", 999) < 180]
                if sb:
                    cx, cy = _center(sb[0][1])
                    s_tap = call_tool("tap", {"device": device, "x": cx, "y": cy, "verify": False})
                else:
                    s_tap = call_tool("tap", {"device": device, "x": 187, "y": 115, "verify": False})
                trace["steps"].append({"step": "open_search", "result": s_tap})
                pause(1.2)
                s_type = call_tool("type_text", {"device": device, "text": target})
                trace["steps"].append({"step": "type_search_target", "result": s_type})
                pause(1.5)
                s_els = call_tool("list_elements", {"device": device, "source": "ocr"})
                s_items = _element_tuples(s_els)
                hits = [(t, f) for t, _, f in s_items if _matches_target_title(t, target) and 125 < f.get("y", 0) < 520]
                if not hits:
                    hits = [(t, f) for t, _, f in s_items if target in t and "搜索" not in t and 125 < f.get("y", 0) < 520]
                if not hits:
                    raise GuardrailAbort(f"Target {target!r} not found in WeChat search OCR results")
                cx, cy = _center(hits[0][1])
                hit_res = call_tool("tap", {"device": device, "x": cx, "y": cy, "verify": False})
                trace["steps"].append({"step": "tap_search_result", "x": cx, "y": cy, "result": hit_res})
                pause(1.5)
        else:
            s_type = call_tool("type_text", {"device": device, "text": target})
            trace["steps"].append({"step": "type_search_target", "result": s_type})
            pause(1.5)
            s_els = call_tool("list_elements", {"device": device, "source": "ocr"})
            s_items = _element_tuples(s_els)
            hits = [(t, f) for t, _, f in s_items if _matches_target_title(t, target) and 125 < f.get("y", 0) < 520]
            if not hits:
                hits = [(t, f) for t, _, f in s_items if target in t and "搜索" not in t and 125 < f.get("y", 0) < 520]
            if not hits:
                raise GuardrailAbort(f"Target {target!r} not found in WeChat search OCR results")
            cx, cy = _center(hits[0][1])
            hit_res = call_tool("tap", {"device": device, "x": cx, "y": cy, "verify": False})
            trace["steps"].append({"step": "tap_search_result", "x": cx, "y": cy, "result": hit_res})
            pause(1.5)

        # Short-poll up to 3 attempts after tapping chat/search result so fast settle_s=0.5 still tolerates iOS transitions
        last_header_err: GuardrailAbort | None = None
        for attempt in range(3):
            elements = timed_call("list_elements", {"device": device, "source": "ocr"})
            try:
                assert_chat_header_matches(target, elements)
                last_header_err = None
                break
            except GuardrailAbort as exc:
                last_header_err = exc
                if attempt < 2:
                    pause(1.0)
        if last_header_err is not None:
            raise last_header_err
        trace["steps"].append({"step": "verify_header_after_open", "ok": True})

    if dry_run:
        trace["status"] = "dry_run_verified_header"
        trace["total_elapsed_ms"] = int((time.monotonic() - started_at) * 1000)
        return trace

    c_items = _element_tuples(elements)
    if any("按住" in t and "说话" in t for t, _, f in c_items if f.get("y", 0) > 680):
        timed_call("tap", {"device": device, "x": 28, "y": 755})
        pause(0.8)
    if not any(t == "发送" and f.get("y", 0) > 450 for t, _, f in c_items):
        timed_call("tap", {"device": device, "x": 185, "y": 755})
        pause(1.0)

    type_res = timed_call("type_text", {"device": device, "text": body})
    trace["steps"].append({"step": "type_message", "result": type_res})
    if isinstance(type_res, dict):
        if type_res.get("outcome") == "unknown" or type_res.get("needs_human_action"):
            raise GuardrailAbort(f"type_text halted by safety state: {type_res}")
        if type_res.get("text_verified") is False:
            raise GuardrailAbort("type_text returned text_verified=False; aborting before send")
    pause(0.6)

    # CC P0 safety check: enforce total wall-clock deadline right BEFORE clicking send so a stalled run never fires stale!
    if total_deadline_s > 0 and (time.monotonic() - started_at) > total_deadline_s:
        raise GuardrailAbort(f"Poki total_deadline_s ({total_deadline_s:.0f}s) exceeded before send; aborted safely")

    pre_els = timed_call("list_elements", {"device": device, "source": "ocr"})
    assert_chat_header_matches(target, pre_els)
    send_btns = [(t, f) for t, _, f in _element_tuples(pre_els) if t == "发送" and f.get("y", 0) > 450]
    if send_btns:
        cx, cy = _center(send_btns[-1][1])
        send_res = timed_call("tap", {"device": device, "x": cx, "y": cy})
        trace["steps"].append({"step": "tap_send_button", "x": cx, "y": cy, "result": send_res})
    else:
        send_res = timed_call("press_key", {"device": device, "key": "return"})
        trace["steps"].append({"step": "press_return", "result": send_res})
    if isinstance(send_res, dict) and send_res.get("outcome") == "unknown":
        raise GuardrailAbort("send action returned outcome=unknown; inspect device before retrying")
    pause(0.8)

    shot_path = audit_dir / f"wechat-send-{ts}-{uuid.uuid4().hex[:8]}.png"
    shot_res = timed_call("save_screenshot", {"device": device, "path": str(shot_path)})
    trace["audit_screenshot"] = str(shot_path)
    trace["steps"].append({"step": "save_screenshot", "result": shot_res})
    trace["status"] = "sent_and_audited"
    trace["total_elapsed_ms"] = int((time.monotonic() - started_at) * 1000)

    if glasses_client is not None:
        try:
            glasses_client.send_notification("✓ 微信已代发", f"对象:{target[:14]}\n内容:{body[:36]}")
            trace["glasses_receipt_sent"] = True
        except Exception as exc:
            trace["glasses_receipt_error"] = str(exc)

    return trace


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Guarded WeChat sender via Poki MCP (OCR-resilient)")
    parser.add_argument("--device", required=True, help="iPhone UDID or name")
    parser.add_argument("--target", required=True, help="Exact WeChat chat/group name (must be in allowlist)")
    parser.add_argument("--message", required=True, help="Message body to send")
    parser.add_argument("--dry-run", action="store_true", help="Only open & verify chat header without typing/sending")
    parser.add_argument("--notify-glasses", action="store_true", help="Push 1-line receipt to RayNeo iO after send")
    args = parser.parse_args(argv)

    glasses = OpenRayneoClient(env_file=DEFAULT_ENV_FILE) if args.notify_glasses else None
    result = send_wechat_guarded(
        device=args.device,
        target_chat=args.target,
        message=args.message,
        call_tool=PokiCLICaller(),
        dry_run=args.dry_run,
        glasses_client=glasses,
        settle_s=0.5,
    )
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
