"""P0 VIP Radar & 3-Way Numbered Triage (100% Local-Only Privacy for Main WeChat DMs).

Design locked via Grill-Me (2026-11-28):
  - A1 Privacy: Main-account WeChat DM plaintext NEVER leaves this Mac (zero cloud LLM calls).
  - A2 Noise Guard: Fixed VIP allowlist (~8-12 key people/groups) in `~/.config/rayneo-hub/vip-radar.json`;
    non-VIP chats are strictly ignored; explicit excluded names are hard-blocked.
  - A3 Trigger: Pull-first ("错过了什么" / "某某发了啥"), always stamped with `截至 HH:MM` freshness,
    cursor-based delta since last check, hard-capped at Top 3 items; passive push <= 3/day.
  - A4 Reply Strategy: Freeze extra hardware 30d; "第N条 我来回/推草稿" pushes a local draft to phone ntfy.
  - Usage Telemetry: Every radar query & triage verb logs metadata (zero plaintext) into `usage_events`
    for 14-day empirical keep/cut evaluation.
"""
from __future__ import annotations

from datetime import datetime, timedelta
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import subprocess
from typing import Any, Callable
import urllib.parse
from xml.etree import ElementTree as ET

from external_sync import compact_spoken_text
from hub_config import get_external_sync_config, get_internal_senders
from triage_engine import DEFAULT_SWATO_LATEST, DecisionItem, _guess_project

try:
    from compression import zstd as _stdlib_zstd
except Exception:  # pragma: no cover
    _stdlib_zstd = None

try:
    import zstandard as _zstd
except Exception:  # pragma: no cover
    _zstd = None

DEFAULT_VIP_RADAR_FILE = Path.home() / ".config" / "rayneo-hub" / "vip-radar.json"
DEFAULT_VAULT_DECRYPTED_DIR = (
    Path.home() / "Library" / "Application Support" / "wechat-local-vault" / "decrypted" / "current"
)
DEFAULT_VAULT_CONFIG_FILE = Path.home() / ".config" / "wechat-local-vault.json"


def _resolve_vault_tool_paths() -> tuple[Path, Path]:
    ext = get_external_sync_config()
    raw_script = str(ext.get("vault_decrypt_script") or os.environ.get("WECHAT_VAULT_DECRYPT_SCRIPT") or "").strip()
    raw_py = str(ext.get("vault_python") or os.environ.get("WECHAT_VAULT_PYTHON") or "").strip()
    script_p = Path(raw_script).expanduser() if raw_script else Path("/nonexistent/decrypt_all_dbs.py")
    py_p = Path(raw_py).expanduser() if raw_py else Path("/nonexistent/python")
    return script_p, py_p


DEFAULT_DECRYPT_SCRIPT, DEFAULT_VAULT_PY = _resolve_vault_tool_paths()

ZSTD_MAGIC = b"\x28\xb5\x2f\xfd"
_ZSTD_DECODER = _zstd.ZstdDecompressor() if _zstd else None

INTERNAL_SENDERS: frozenset[str] = get_internal_senders()

_AI_ACTION_RE = re.compile(
    r"(?i)(报错|错误|失败|异常|超时|挂了|崩了|500|502|503|504|403|429|bug|pr\s*#?\d+|代码|接口|日志|排查|修复|发版|上线|部署|迁移|网关|渠道|倍率|限流)"
)
_REPLY_NEEDED_RE = re.compile(
    r"(?i)(\?|？|吗|呢|请|麻烦|帮忙|确认|看下|看一下|回复|怎么|什么时候|多久|急|紧急|报价|价格|退款|打款|发票|对接|明天|今天)"
)
_ACK_ONLY_RE = re.compile(
    r"(?i)^[\s\[抱拳\]\[玫瑰\]\[握手\]\[OK\]\[好的\]🙏👌👍🤝]*(好的|好哒|好嘞|收到|明白|了解|知道了|ok|okay|行|嗯+|谢谢|感谢|辛苦了?|多谢|没问题|可以)[!！。.~～\s\[抱拳\]\[玫瑰\]\[握手\]🙏👌👍🤝]*$"
)
_AD_SPAM_RE = re.compile(
    r"(?i)(代发\s*AI[-_\s]?token\s*群广告|纯净原生住宅IP|今日优质资源|最稳定最划算最低价|打包出\d+个.*母号)"
)

_URL_RE = re.compile(r"https?://([^\s/]+)\S*", re.IGNORECASE)
_WXID_RE = re.compile(r"\bwxid_[A-Za-z0-9_-]+\b")
_PHONE_RE = re.compile(r"(?<!\d)(?:\+?86[\s-]?)?1[3-9]\d[\s-]?\d{4}[\s-]?\d{4}(?!\d)")
_SECRET_RE = re.compile(
    r"(?i)(?:\bsk-[A-Za-z0-9_-]{12,}|\bgh[pousr]_[A-Za-z0-9]{20,}|\b(?:api[_-]?key|token|secret|bearer)\s*[:=]\s*[A-Za-z0-9_./+-]{8,})"
)
_OTP_RE = re.compile(r"((?:验证码|校验码|动态码|确认码|otp|code)[^\n，。；]{0,10})(\d{6})", re.IGNORECASE)
_BANK_RE = re.compile(r"(?<!\d)(?:\d[\s-]?){15,18}\d(?!\d)")

_TYPE_LABELS: dict[int, str] = {
    1: "文本",
    3: "图片",
    34: "语音",
    42: "名片",
    43: "视频",
    47: "表情",
    48: "位置",
    49: "链接/文件",
    50: "通话",
    10000: "系统",
    10002: "撤回",
}

DEFAULT_VIP_CONFIG: dict[str, Any] = {
    "max_items": 3,
    "daily_passive_push_cap": 3,
    "local_only_privacy": True,
    "excluded_names": [],
    "vips": [],
}


def redact_local(text: str, max_len: int = 80) -> str:
    """Strictly redact sensitive tokens, phones, bank cards, URLs, wxids locally before any summary/push."""
    s = str(text or "").replace("\x00", "").strip()
    if not s:
        return ""
    s = _SECRET_RE.sub("[密钥]", s)
    s = _URL_RE.sub(r"[链接:\1]", s)
    s = _WXID_RE.sub("[微信号]", s)
    s = _BANK_RE.sub("[卡号]", s)
    s = _PHONE_RE.sub("[手机号]", s)
    s = _OTP_RE.sub(r"\1[验证码]", s)
    s = re.sub(r"\s+", " ", s).strip()
    if len(s) > max_len:
        s = s[: max(10, max_len - 1)].rstrip(" ，,；;:") + "…"
    return s


def chat_alias(chat_key: str, *, salt: str = "") -> str:
    """Return a stable opaque alias (`chat_<10hex>`) so raw WeChat names/groups never leave this Mac."""
    raw = f"{salt}|{str(chat_key or '').strip()}".encode("utf-8")
    return "chat_" + hashlib.sha256(raw).hexdigest()[:10]


def load_vip_radar_config(path: Path = DEFAULT_VIP_RADAR_FILE) -> dict[str, Any]:
    if not path.exists():
        return json.loads(json.dumps(DEFAULT_VIP_CONFIG, ensure_ascii=False))
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            return json.loads(json.dumps(DEFAULT_VIP_CONFIG, ensure_ascii=False))
    except (OSError, json.JSONDecodeError):
        return json.loads(json.dumps(DEFAULT_VIP_CONFIG, ensure_ascii=False))
    merged = {
        "max_items": max(1, min(5, int(data.get("max_items") or 3))),
        "daily_passive_push_cap": max(0, min(5, int(data.get("daily_passive_push_cap", 3)))),
        "local_only_privacy": True,  # Hard-enforced per Grill-Me A1
        "excluded_names": [str(x).strip() for x in (data.get("excluded_names") or []) if str(x).strip()],
        "vips": [],
    }
    excluded_low = {x.lower() for x in merged["excluded_names"]}
    for entry in data.get("vips") or []:
        if not isinstance(entry, dict):
            continue
        name = str(entry.get("name") or "").strip()
        if not name or name.lower() in excluded_low:
            continue
        aliases = [
            str(a).strip()
            for a in (entry.get("aliases") or [])
            if str(a).strip() and str(a).strip().lower() not in excluded_low
        ]
        merged["vips"].append(
            {
                "name": name,
                "aliases": aliases,
                "kind": str(entry.get("kind") or "auto").strip().lower(),
                "project": str(entry.get("project") or "general").strip().lower() or "general",
                "priority": int(entry.get("priority") or 2),
                "passive_push": bool(entry.get("passive_push", False)),
            }
        )
    return merged


def save_vip_radar_config(config: dict[str, Any], path: Path = DEFAULT_VIP_RADAR_FILE) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(config, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    os.chmod(tmp, 0o600)
    tmp.replace(path)
    return path


def add_vip_entry(
    *,
    name: str,
    aliases: list[str] | None = None,
    kind: str = "auto",
    project: str = "general",
    priority: int = 1,
    passive_push: bool = False,
    path: Path = DEFAULT_VIP_RADAR_FILE,
) -> dict[str, Any]:
    cfg = load_vip_radar_config(path)
    clean_name = name.strip()
    if not clean_name:
        raise ValueError("VIP name must be non-empty")
    excluded_low = {x.lower() for x in cfg.get("excluded_names") or []}
    if clean_name.lower() in excluded_low:
        raise ValueError(f"{clean_name!r} is in excluded_names")
    clean_aliases = [a.strip() for a in (aliases or []) if a.strip() and a.strip() != clean_name]
    updated = False
    for entry in cfg["vips"]:
        if entry["name"] == clean_name:
            entry["aliases"] = sorted(set(entry.get("aliases") or []) | set(clean_aliases))
            entry["kind"] = kind
            entry["project"] = project
            entry["priority"] = int(priority)
            entry["passive_push"] = bool(passive_push)
            updated = True
            break
    if not updated:
        cfg["vips"].append(
            {
                "name": clean_name,
                "aliases": clean_aliases,
                "kind": kind,
                "project": project,
                "priority": int(priority),
                "passive_push": bool(passive_push),
            }
        )
    save_vip_radar_config(cfg, path)
    return {"saved": True, "updated": updated, "name": clean_name, "total_vips": len(cfg["vips"]), "path": str(path)}


def match_vip_entry(spoken: str, config: dict[str, Any]) -> dict[str, Any] | None:
    """Resolve spoken name/alias strictly within configured VIPs (never outside VIP list)."""
    q = re.sub(r"[\s，,。！？!?的]+$", "", (spoken or "").strip())
    if not q:
        return None
    q_low = q.lower()
    excluded_low = {x.lower() for x in (config.get("excluded_names") or [])}
    if q_low in excluded_low:
        return None
    vips = config.get("vips") or []
    # 1. Exact match on name or alias
    for v in vips:
        if q_low == v["name"].lower() or any(q_low == a.lower() for a in v.get("aliases") or []):
            return v
    # 2. Substring match (prefer longest matching token)
    best: tuple[int, dict[str, Any]] | None = None
    for v in vips:
        tokens = [v["name"], *(v.get("aliases") or [])]
        for tok in tokens:
            t_low = tok.lower()
            if len(t_low) >= 2 and (q_low in t_low or t_low in q_low):
                score = min(len(q_low), len(t_low))
                if best is None or score > best[0]:
                    best = (score, v)
    return best[1] if best else None


def maybe_refresh_vault_safely(
    *,
    vault_config_file: Path = DEFAULT_VAULT_CONFIG_FILE,
    decrypt_script: Path = DEFAULT_DECRYPT_SCRIPT,
    vault_py: Path = DEFAULT_VAULT_PY,
    runner: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
) -> dict[str, Any]:
    """Refresh local WeChat decrypted DB ONLY when source DB is readable (prevents upstream unlink-on-EPERM bug!)."""
    if not vault_config_file.is_file() or not decrypt_script.is_file():
        return {"refreshed": False, "reason": "script_or_config_missing"}
    try:
        vcfg = json.loads(vault_config_file.read_text(encoding="utf-8"))
        db_base = Path(str(vcfg.get("db_base_path") or "")).expanduser()
        if not db_base.name:
            wxid = str(vcfg.get("wxid") or "").strip()
            if wxid:
                db_base = (
                    Path("~/Library/Containers/com.tencent.xinWeChat/Data/Documents/xwechat_files").expanduser()
                    / wxid
                    / "db_storage"
                )
        probe = db_base / "session" / "session.db"
        if not probe.is_file():
            return {"refreshed": False, "reason": "source_db_missing"}
        # CRITICAL SAFETY GUARD: prove macOS TCC actually allows reading raw WeChat container before running decrypt_all_dbs.py!
        with probe.open("rb") as fh:
            if not fh.read(1):
                return {"refreshed": False, "reason": "source_db_empty"}
    except PermissionError:
        return {"refreshed": False, "reason": "no_full_disk_access"}
    except OSError as exc:
        return {"refreshed": False, "reason": f"probe_error:{type(exc).__name__}"}

    py_bin = str(vault_py) if vault_py.is_file() else "python3"
    try:
        proc = runner(
            [py_bin, str(decrypt_script), "--mode", "incremental", "--no-manifest"],
            capture_output=True,
            text=True,
            timeout=15,
        )
        return {"refreshed": proc.returncode == 0, "rc": proc.returncode}
    except Exception as exc:
        return {"refreshed": False, "reason": str(exc)}


def _decode_msg_value(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, str):
        return value
    data = bytes(value)
    if not data:
        return ""
    if data.startswith(ZSTD_MAGIC):
        if _stdlib_zstd is not None:
            try:
                data = _stdlib_zstd.decompress(data)
            except Exception:
                return ""
        elif _ZSTD_DECODER is not None:
            try:
                data = _ZSTD_DECODER.decompress(data, max_output_size=500000)
            except Exception:
                try:
                    with _ZSTD_DECODER.stream_reader(data) as reader:
                        data = reader.read()
                except Exception:
                    return ""
        else:
            return ""
    return data.decode("utf-8", errors="replace")


def _load_self_wxid(vault_config_file: Path = DEFAULT_VAULT_CONFIG_FILE) -> str:
    if not vault_config_file.is_file():
        return ""
    try:
        data = json.loads(vault_config_file.read_text(encoding="utf-8"))
        return str(data.get("wxid") or "").strip() if isinstance(data, dict) else ""
    except (OSError, json.JSONDecodeError):
        return ""


def _extract_readable_msg(raw_content: str, local_type: int | None, is_group: bool) -> tuple[str, str]:
    """Return (sender_wxid, readable_text) locally without calling any cloud API."""
    base_type = int(local_type or 1) & 0xFFFFFFFF
    sender_wxid = ""
    body = raw_content.strip()
    if is_group and ":\n" in body:
        prefix, rest = body.split(":\n", 1)
        if len(prefix) <= 64 and "\n" not in prefix and not prefix.startswith("<"):
            sender_wxid = prefix.strip()
            body = rest.strip()

    if base_type in (10000, 10002):
        return sender_wxid, ""

    if base_type == 1:
        return sender_wxid, body

    if base_type == 49 and "<" in body:
        try:
            xml_start = body.find("<msg")
            if xml_start < 0:
                xml_start = body.find("<appmsg")
            root = ET.fromstring(body[xml_start:] if xml_start >= 0 else body)
            title = (root.findtext(".//appmsg/title") or root.findtext(".//title") or "").strip()
            app_type = (root.findtext(".//appmsg/type") or "").strip()
            if app_type == "6" and title:
                return sender_wxid, f"[文件:{title}]"
            if app_type == "57" and title:
                return sender_wxid, title
            if title:
                return sender_wxid, f"[分享:{title}]"
        except Exception:
            pass
        return sender_wxid, "[链接/文件]"

    lbl = _TYPE_LABELS.get(base_type, "")
    return sender_wxid, f"[{lbl}]" if lbl else ""


def _open_ro_sqlite(path: Path) -> sqlite3.Connection:
    uri = f"file:{urllib.parse.quote(str(path))}?mode=ro"
    con = sqlite3.connect(uri, uri=True, timeout=3.0)
    con.row_factory = sqlite3.Row
    return con


def _classify_suggestion(text: str, *, last_by_us: bool, is_dm: bool) -> tuple[str, str]:
    """Return (action_code, spoken_label) using 100% local rules."""
    if last_by_us:
        return "fyi", "仅知悉"
    if _AI_ACTION_RE.search(text):
        return "give_ai", "建议交AI"
    if is_dm or _REPLY_NEEDED_RE.search(text):
        return "reply_human", "建议你回"
    return "fyi", "仅知悉"


def _make_local_reply_draft(chat_name: str, summary: str) -> str:
    """Generate a safe, polite local Chinese short reply draft (zero cloud LLM call)."""
    if any(k in summary for k in ("报价", "价格", "倍率", "确认", "审批", "拍板")):
        return "收到，我看一下具体细节，稍后给你确认。"
    if any(k in summary for k in ("报错", "500", "502", "超时", "故障", "问题", "异常")):
        return "收到，我马上安排技术排查，有进展第一时间同步你。"
    if any(k in summary for k in ("文件", "书", "链接", "分享")):
        return "收到，感谢分享，我先存下来有空细看。"
    return "收到，稍等我处理完马上回你。"


def _compute_vault_freshness(decrypted_dir: Path, swato_json: Path) -> tuple[str, bool]:
    """Return (hhmm_str, has_vault_dbs)."""
    db_candidates = [
        decrypted_dir / "message" / "message_0.db",
        decrypted_dir / "session" / "session.db",
        decrypted_dir / "contact" / "contact.db",
    ]
    mtimes: list[float] = []
    has_vault = False
    for p in db_candidates:
        if p.is_file() and p.stat().st_size > 0:
            has_vault = True
            mtimes.append(p.stat().st_mtime)
    if not has_vault and swato_json.is_file():
        mtimes.append(swato_json.stat().st_mtime)
    if not mtimes:
        return datetime.now().strftime("%H:%M"), False
    latest_dt = datetime.fromtimestamp(max(mtimes))
    return latest_dt.strftime("%H:%M"), has_vault


def _read_vip_from_swato_fallback(
    swato_json: Path,
    vip_config: dict[str, Any],
    *,
    target_vip: dict[str, Any] | None = None,
    since_ts: int = 0,
    per_chat_since: dict[str, int] | None = None,
) -> list[dict[str, Any]]:
    """Fallback when local decrypted DBs are temporarily unavailable: match VIPs against swato-watch/latest.json."""
    if not swato_json.is_file():
        return []
    try:
        data = json.loads(swato_json.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return []
    vips = [target_vip] if target_vip else (vip_config.get("vips") or [])
    if not vips:
        return []
    cursors = per_chat_since or {}
    out: list[dict[str, Any]] = []
    for key in ("urgent_clients", "urgent_suppliers", "normal_updates"):
        for row in data.get(key) or []:
            disp = str(row.get("display") or row.get("remark") or row.get("nick") or "").strip()
            if not disp:
                continue
            matched = match_vip_entry(disp, {"vips": vips, "excluded_names": vip_config.get("excluded_names") or []})
            if not matched:
                continue
            username = str(row.get("username") or "")
            last_ts = int(row.get("last_ts") or 0)
            chat_floor = max(since_ts, int(cursors.get(username) or 0), int(cursors.get(matched["name"]) or 0))
            if target_vip is None and last_ts > 0 and last_ts <= chat_floor:
                continue
            last_by_us = bool(row.get("last_by_us"))
            if target_vip is None and last_by_us:
                continue
            snips = row.get("snippets") or []
            last_sn = snips[-1] if snips else {}
            txt = redact_local(str(last_sn.get("text") or ""), 65) or "有新动态"
            act_code, act_label = _classify_suggestion(txt, last_by_us=last_by_us, is_dm=(matched.get("kind") == "dm"))
            out.append(
                {
                    "vip_name": matched["name"],
                    "display_name": disp,
                    "username": username,
                    "kind": matched.get("kind") or ("group" if username.endswith("@chatroom") else "dm"),
                    "project": matched.get("project") or _guess_project(disp, txt),
                    "priority": int(matched.get("priority") or 2),
                    "passive_push": bool(matched.get("passive_push", False)),
                    "last_ts": last_ts,
                    "last_time_str": str(last_sn.get("time") or ""),
                    "last_by_us": last_by_us,
                    "has_alert": key != "normal_updates",
                    "summary": compact_spoken_text(txt, 40),
                    "detail_redacted": compact_spoken_text(txt, 95),
                    "suggested_action": act_code,
                    "suggested_label": act_label,
                    "draft_reply": _make_local_reply_draft(disp, txt),
                    "source": "swato_fallback",
                }
            )
    return out


def scan_vip_messages_local(
    vip_config: dict[str, Any],
    *,
    decrypted_dir: Path = DEFAULT_VAULT_DECRYPTED_DIR,
    swato_json: Path = DEFAULT_SWATO_LATEST,
    since_ts: int = 0,
    per_chat_since: dict[str, int] | None = None,
    target_vip: dict[str, Any] | None = None,
    lookback_hours: int = 24,
    try_refresh: bool = False,
    self_wxid: str | None = None,
) -> dict[str, Any]:
    """Scan ONLY configured VIP chats from local decrypted WeChat vault (100% local, zero cloud calls)."""
    refresh_info = maybe_refresh_vault_safely() if try_refresh else {"refreshed": False, "reason": "skipped"}
    as_of_hhmm, has_vault = _compute_vault_freshness(decrypted_dir, swato_json)
    cursors = per_chat_since or {}
    eff_self_wxid = _load_self_wxid() if self_wxid is None else self_wxid

    if not has_vault:
        fb_items = _read_vip_from_swato_fallback(
            swato_json, vip_config, target_vip=target_vip, since_ts=since_ts, per_chat_since=cursors
        )
        fb_items.sort(key=lambda x: (0 if x["has_alert"] else 1, x["priority"], -x["last_ts"]))
        return {
            "ok": True,
            "vault_ready": False,
            "as_of_hhmm": as_of_hhmm,
            "refresh": refresh_info,
            "items": fb_items,
        }

    contact_db = decrypted_dir / "contact" / "contact.db"
    session_db = decrypted_dir / "session" / "session.db"
    msg_dir = decrypted_dir / "message"
    shards = sorted(
        [p for p in msg_dir.iterdir() if p.is_file() and re.match(r"^message_\d+\.db$", p.name)],
        key=lambda p: int(p.stem.split("_")[1]),
    ) if msg_dir.is_dir() else []

    if not contact_db.is_file() or not shards:
        fb_items = _read_vip_from_swato_fallback(
            swato_json, vip_config, target_vip=target_vip, since_ts=since_ts, per_chat_since=cursors
        )
        return {"ok": True, "vault_ready": False, "as_of_hhmm": as_of_hhmm, "refresh": refresh_info, "items": fb_items}

    # 1. Load contacts & map configured VIPs strictly
    contacts_by_user: dict[str, dict[str, str]] = {}
    name_to_users: list[tuple[str, str, str, str]] = []  # (username, remark, nick, display)
    excluded_low = {x.lower() for x in (vip_config.get("excluded_names") or [])}

    c_con = _open_ro_sqlite(contact_db)
    try:
        for row in c_con.execute("SELECT username, remark, nick_name FROM contact"):
            u = str(row["username"] or "").strip()
            if not u or u.startswith("gh_"):
                continue
            rem = str(row["remark"] or "").strip()
            nk = str(row["nick_name"] or "").strip()
            disp = rem or nk or u
            contacts_by_user[u] = {"remark": rem, "nick": nk, "display": disp}
            if rem.lower() in excluded_low or nk.lower() in excluded_low:
                continue
            name_to_users.append((u, rem, nk, disp))
    finally:
        c_con.close()

    sessions: dict[str, tuple[int, int]] = {}
    if session_db.is_file() and session_db.stat().st_size > 0:
        s_con = _open_ro_sqlite(session_db)
        try:
            for row in s_con.execute("SELECT username, unread_count, last_timestamp FROM SessionTable"):
                sessions[str(row["username"] or "")] = (int(row["unread_count"] or 0), int(row["last_timestamp"] or 0))
        except sqlite3.Error:
            pass
        finally:
            s_con.close()

    # Resolve target VIP list -> exact WeChat usernames
    vips_to_check = [target_vip] if target_vip else (vip_config.get("vips") or [])
    resolved_targets: list[tuple[dict[str, Any], str, str]] = []  # (vip_entry, username, display)
    seen_users: set[str] = set()
    for vip in vips_to_check:
        vname_low = vip["name"].lower()
        aliases_low = [a.lower() for a in (vip.get("aliases") or [])]
        want_kind = vip.get("kind") or "auto"
        cand: tuple[int, str, str] | None = None  # (rank, username, display)
        for u, rem, nk, disp in name_to_users:
            is_grp = u.endswith("@chatroom")
            if want_kind == "dm" and is_grp:
                continue
            if want_kind == "group" and not is_grp:
                continue
            r_low, n_low = rem.lower(), nk.lower()
            rank = 99
            if r_low == vname_low:
                rank = 0
            elif n_low == vname_low:
                rank = 1
            elif r_low in aliases_low or n_low in aliases_low:
                rank = 2
            elif len(vname_low) >= 2 and (vname_low in r_low or vname_low in n_low):
                rank = 3
            if rank < 99:
                # Prefer active session among ties
                _, lts = sessions.get(u, (0, 0))
                score = rank * 10 - (1 if lts > 0 else 0)
                if cand is None or score < cand[0]:
                    cand = (score, u, disp)
        if cand and cand[1] not in seen_users:
            seen_users.add(cand[1])
            resolved_targets.append((vip, cand[1], cand[2]))

    # Open shards once read-only (load Name2Id for accurate real_sender_id -> wxid detection in DMs & groups)
    now_ts = int(datetime.now().timestamp())
    base_since = since_ts if since_ts > 0 else (now_ts - lookback_hours * 3600)
    shard_cons: list[tuple[sqlite3.Connection, set[str], dict[int, str]]] = []
    results: list[dict[str, Any]] = []
    try:
        for sp in shards:
            con = _open_ro_sqlite(sp)
            tables = {
                r[0]
                for r in con.execute("SELECT name FROM sqlite_master WHERE type='table' AND name LIKE 'Msg_%'").fetchall()
            }
            id_to_wxid: dict[int, str] = {}
            try:
                for nr in con.execute("SELECT rowid, user_name FROM Name2Id").fetchall():
                    id_to_wxid[int(nr[0])] = str(nr[1] or "").strip()
            except sqlite3.Error:
                pass
            shard_cons.append((con, tables, id_to_wxid))

        for vip, username, display in resolved_targets:
            tbl = "Msg_" + hashlib.md5(username.encode("utf-8")).hexdigest()
            is_group = username.endswith("@chatroom")
            matched_con: sqlite3.Connection | None = None
            matched_id_map: dict[int, str] = {}
            for con, tables, id_map in shard_cons:
                if tbl in tables:
                    matched_con = con
                    matched_id_map = id_map
                    break
            if matched_con is None:
                continue
            matched_con.text_factory = str
            cols = {r[1] for r in matched_con.execute(f"PRAGMA table_info([{tbl}])").fetchall()}
            ts_col = "create_time" if "create_time" in cols else ("timestamp" if "timestamp" in cols else "")
            lid_col = "local_id" if "local_id" in cols else "rowid"
            type_col = "local_type" if "local_type" in cols else ("type" if "type" in cols else "1")
            body_col = "message_content" if "message_content" in cols else ("content" if "content" in cols else "''")
            comp_col = "compress_content" if "compress_content" in cols else "''"
            rsid_col = "real_sender_id" if "real_sender_id" in cols else "0"
            if not ts_col:
                continue
            chat_since = base_since
            if target_vip is None:
                chat_since = max(base_since, int(cursors.get(username) or 0), int(cursors.get(vip["name"]) or 0))
            sql = (
                f"SELECT {lid_col} AS lid, {ts_col} AS ts, {type_col} AS ltype, {rsid_col} AS rsid, "
                f"{body_col} AS content, {comp_col} AS comp "
                f"FROM [{tbl}] WHERE {ts_col} > ? ORDER BY {ts_col} DESC, {lid_col} DESC LIMIT 12"
            )
            # CRITICAL: WCDB stores ZSTD-compressed bytes inside TEXT columns -> text_factory=bytes prevents UTF-8 decode crashes!
            matched_con.text_factory = bytes
            try:
                rows = matched_con.execute(sql, (chat_since,)).fetchall()
            finally:
                matched_con.text_factory = str
            if not rows:
                continue
            rows.reverse()

            parsed_msgs: list[dict[str, Any]] = []
            for r in rows:
                raw_txt = _decode_msg_value(r["content"]) or _decode_msg_value(r["comp"])
                sender_id, readable = _extract_readable_msg(raw_txt, r["ltype"], is_group)
                if not readable:
                    continue
                rsid = int(r["rsid"] or 0)
                if not sender_id and rsid and rsid in matched_id_map:
                    sender_id = matched_id_map[rsid]
                is_self_msg = False
                if eff_self_wxid and sender_id == eff_self_wxid:
                    is_self_msg = True
                sender_name = ""
                if is_self_msg:
                    sender_name = "我"
                elif sender_id:
                    sc = contacts_by_user.get(sender_id)
                    sender_name = sc["display"] if sc else sender_id
                    if sender_name in get_internal_senders():
                        is_self_msg = True
                parsed_msgs.append(
                    {
                        "ts": int(r["ts"] or 0),
                        "sender": sender_name,
                        "is_self": is_self_msg,
                        "text": redact_local(readable, 75),
                    }
                )
            if not parsed_msgs:
                continue

            last_m = parsed_msgs[-1]
            last_by_us = bool(last_m["is_self"] or last_m["sender"] in get_internal_senders())
            # Filter out our own last replies, pure ack, and spam during "错过了什么" scan (keep for explicit named query!)
            if target_vip is None:
                if last_by_us:
                    continue
                if _AD_SPAM_RE.search(last_m["text"]):
                    continue
                if len(parsed_msgs) == 1 and _ACK_ONLY_RE.match(last_m["text"]):
                    continue

            combined_parts: list[str] = []
            for m in parsed_msgs[-3:]:
                if is_group and m["sender"]:
                    prefix = f"{m['sender'][:6]}:"
                elif not is_group and m["is_self"]:
                    prefix = "你:"
                else:
                    prefix = ""
                combined_parts.append(f"{prefix}{m['text']}")
            combined_text = "；".join(combined_parts)
            summary_short = compact_spoken_text(last_m["text"], 28)
            detail_redacted = compact_spoken_text(combined_text, 95)
            has_alert = bool(_AI_ACTION_RE.search(combined_text))
            act_code, act_label = _classify_suggestion(
                combined_text, last_by_us=last_by_us, is_dm=not is_group
            )
            proj = vip.get("project") or "general"
            if proj == "general":
                proj = _guess_project(display, combined_text)
            last_dt = datetime.fromtimestamp(last_m["ts"]) if last_m["ts"] > 0 else datetime.now()
            results.append(
                {
                    "vip_name": vip["name"],
                    "display_name": display,
                    "username": username,
                    "kind": "group" if is_group else "dm",
                    "project": proj,
                    "priority": int(vip.get("priority") or 2),
                    "passive_push": bool(vip.get("passive_push", False)),
                    "last_ts": last_m["ts"],
                    "last_time_str": last_dt.strftime("%H:%M"),
                    "last_by_us": last_by_us,
                    "has_alert": has_alert,
                    "msg_count": len(parsed_msgs),
                    "summary": summary_short,
                    "detail_redacted": detail_redacted,
                    "suggested_action": act_code,
                    "suggested_label": act_label,
                    "draft_reply": _make_local_reply_draft(display, combined_text),
                    "source": "vault_local",
                }
            )
    finally:
        for con, _, _ in shard_cons:
            try:
                con.close()
            except Exception:
                pass

    results.sort(key=lambda x: (0 if x["has_alert"] else 1, x["priority"], -x["last_ts"]))
    return {
        "ok": True,
        "vault_ready": True,
        "as_of_hhmm": as_of_hhmm,
        "refresh": refresh_info,
        "items": results,
    }


def _load_per_chat_cursors(store: Any) -> dict[str, int]:
    raw = store.get_kv("vip_radar_cursors", "")
    if not raw:
        return {}
    try:
        data = json.loads(raw)
        if isinstance(data, dict):
            return {str(k): int(v) for k, v in data.items() if str(k) and int(v) > 0}
    except (json.JSONDecodeError, ValueError, TypeError):
        pass
    return {}


def _save_per_chat_cursors(store: Any, cursors: dict[str, int]) -> None:
    store.set_kv("vip_radar_cursors", json.dumps(cursors, ensure_ascii=False))


def query_missed_vip(
    store: Any,
    *,
    vip_config_path: Path = DEFAULT_VIP_RADAR_FILE,
    decrypted_dir: Path = DEFAULT_VAULT_DECRYPTED_DIR,
    swato_json: Path = DEFAULT_SWATO_LATEST,
    try_refresh: bool = True,
    self_wxid: str | None = None,
) -> dict[str, Any]:
    """P0-a: '我回来了，错过了什么' — per-chat cursor delta over fixed VIP list, max 3 items, stamped with HH:MM."""
    cfg = load_vip_radar_config(vip_config_path)
    max_items = int(cfg.get("max_items") or 3)
    per_chat_cursors = _load_per_chat_cursors(store)
    now_ts = int(datetime.now().timestamp())
    since_ts = now_ts - 12 * 3600

    scan = scan_vip_messages_local(
        cfg,
        decrypted_dir=decrypted_dir,
        swato_json=swato_json,
        since_ts=since_ts,
        per_chat_since=per_chat_cursors,
        try_refresh=try_refresh,
        self_wxid=self_wxid,
    )
    items = scan["items"]
    as_of = scan["as_of_hhmm"]
    shown = items[:max_items]
    extra = max(0, len(items) - len(shown))

    store.log_usage_event("radar_missed", target=f"shown={len(shown)}", detail=f"vault={scan['vault_ready']}")

    if not shown:
        note = "" if scan["vault_ready"] else "（本地微信库等待刷新）"
        reply = f"截至{as_of}，VIP名单内暂无新动态{note}。"
        return {"ok": True, "as_of_hhmm": as_of, "items": [], "reply": reply}

    # Persist exact numbered batch (1..N) for P0-b follow-up commands ("第1条 知道了/我来回/给AI")
    batch = [
        {
            "index": idx,
            "vip_name": it["vip_name"],
            "display_name": it["display_name"],
            "username": it.get("username") or "",
            "project": it["project"],
            "summary": it["summary"],
            "detail_redacted": it["detail_redacted"],
            "suggested_action": it["suggested_action"],
            "suggested_label": it["suggested_label"],
            "draft_reply": it["draft_reply"],
            "last_ts": it["last_ts"],
            "acked": False,
        }
        for idx, it in enumerate(shown, 1)
    ]
    store.set_kv("vip_radar_batch", json.dumps(batch, ensure_ascii=False))

    circle = ("①", "②", "③", "④", "⑤")
    parts = [
        f"{circle[i]}{it['vip_name'][:6]}：{it['summary'][:16]}（{it['suggested_label']}）"
        for i, it in enumerate(shown)
    ]
    tail = f"另有{extra}条回Mac看。" if extra > 0 else "处置请说第1条知道了、我来回或给AI。"
    reply = compact_spoken_text(f"截至{as_of}，新动态{len(shown)}条：{'；'.join(parts)}。{tail}", max_chars=135)
    return {"ok": True, "as_of_hhmm": as_of, "items": batch, "extra": extra, "reply": reply}


def query_named_vip(
    store: Any,
    spoken_target: str,
    *,
    vip_config_path: Path = DEFAULT_VIP_RADAR_FILE,
    decrypted_dir: Path = DEFAULT_VAULT_DECRYPTED_DIR,
    swato_json: Path = DEFAULT_SWATO_LATEST,
    try_refresh: bool = True,
    self_wxid: str | None = None,
) -> dict[str, Any]:
    """P0-a: '某VIP发了什么 / 售前群有事吗' — single-VIP local lookup stamped with HH:MM, stored as #1 for follow-up."""
    cfg = load_vip_radar_config(vip_config_path)
    vip = match_vip_entry(spoken_target, cfg)
    store.log_usage_event("radar_named", target=spoken_target[:24], detail=f"matched={vip['name'] if vip else 'none'}")
    if not vip:
        return {
            "ok": False,
            "matched": None,
            "reply": f"「{spoken_target[:12]}」不在VIP名单，按隐私规则未读取。如需关注请加入vip-radar配置。",
        }

    scan = scan_vip_messages_local(
        cfg,
        decrypted_dir=decrypted_dir,
        swato_json=swato_json,
        since_ts=0,
        target_vip=vip,
        lookback_hours=48,
        try_refresh=try_refresh,
        self_wxid=self_wxid,
    )
    as_of = scan["as_of_hhmm"]
    items = scan["items"]
    if not items:
        note = "" if scan["vault_ready"] else "（本地库待刷新）"
        return {
            "ok": True,
            "matched": vip["name"],
            "as_of_hhmm": as_of,
            "items": [],
            "reply": f"截至{as_of}，{vip['name']}近48小时暂无新消息{note}。",
        }

    it = items[0]
    batch = [
        {
            "index": 1,
            "vip_name": it["vip_name"],
            "display_name": it["display_name"],
            "username": it.get("username") or "",
            "project": it["project"],
            "summary": it["summary"],
            "detail_redacted": it["detail_redacted"],
            "suggested_action": it["suggested_action"],
            "suggested_label": it["suggested_label"],
            "draft_reply": it["draft_reply"],
            "last_ts": it["last_ts"],
            "acked": False,
        }
    ]
    store.set_kv("vip_radar_batch", json.dumps(batch, ensure_ascii=False))
    reply = compact_spoken_text(
        f"截至{as_of}，{it['vip_name']}（{it['last_time_str']}）：{it['detail_redacted']}。{it['suggested_label']}，可说知道了、我来回或给AI。",
        max_chars=130,
    )
    return {"ok": True, "matched": vip["name"], "as_of_hhmm": as_of, "items": batch, "reply": reply}


def handle_vip_triage_action(
    store: Any,
    *,
    action: str,
    index: int | None = None,
    notifier: Any = None,
) -> dict[str, Any]:
    """P0-b: Execute 3-way numbered triage on the active `vip_radar_batch` (ack / ack_all / remind_reply / give_ai)."""
    raw = store.get_kv("vip_radar_batch", "")
    try:
        batch = json.loads(raw) if raw else []
    except json.JSONDecodeError:
        batch = []
    if not isinstance(batch, list) or not batch:
        return {"ok": False, "reply": "当前没有待分拣的VIP动态，请先说「错过了什么」或点名查某位联系人。"}

    def _mark_item_cursor(cursors: dict[str, int], item: dict[str, Any]) -> None:
        item["acked"] = True
        ts = int(item.get("last_ts") or 0)
        if ts <= 0:
            return
        u = str(item.get("username") or "").strip()
        vn = str(item.get("vip_name") or "").strip()
        if u and ts > cursors.get(u, 0):
            cursors[u] = ts
        if vn and ts > cursors.get(vn, 0):
            cursors[vn] = ts

    if action == "ack_all":
        cursors = _load_per_chat_cursors(store)
        cnt = 0
        for item in batch:
            if not item.get("acked"):
                cnt += 1
            _mark_item_cursor(cursors, item)
        store.set_kv("vip_radar_batch", json.dumps(batch, ensure_ascii=False))
        _save_per_chat_cursors(store, cursors)
        store.log_usage_event("triage_ack_all", target=f"count={cnt or len(batch)}")
        return {"ok": True, "action": "ack_all", "count": cnt or len(batch), "reply": f"已全部记下这{len(batch)}条动态，下次不再重复报。"}

    chosen: dict[str, Any] | None = None
    if index is not None and index >= 1:
        for item in batch:
            if int(item.get("index") or 0) == index:
                chosen = item
                break
        if chosen is None:
            return {"ok": False, "reply": f"当前只有{len(batch)}条动态，没有第{index}条。"}
    else:
        # Unnumbered ("知道了" / "我来回" / "给AI") picks the first un-acked item (strictly unambiguous when 1 item!)
        unacked = [it for it in batch if not it.get("acked")]
        if len(unacked) == 1:
            chosen = unacked[0]
        elif len(unacked) > 1:
            return {"ok": False, "reply": f"当前有{len(unacked)}条动态，请带上序号，比如「第1条 知道了」或「第2条 给AI」。"}
        else:
            chosen = batch[0]

    idx = int(chosen["index"])
    vname = str(chosen["vip_name"])
    last_ts = int(chosen.get("last_ts") or 0)

    def _advance_cursor_and_ack() -> None:
        cursors = _load_per_chat_cursors(store)
        _mark_item_cursor(cursors, chosen)
        store.set_kv("vip_radar_batch", json.dumps(batch, ensure_ascii=False))
        _save_per_chat_cursors(store, cursors)

    if action == "ack":
        _advance_cursor_and_ack()
        store.log_usage_event("triage_ack", target=vname, detail=f"idx={idx}")
        return {"ok": True, "action": "ack", "index": idx, "vip_name": vname, "reply": f"已记下第{idx}条（{vname}），下次不再重复报。"}

    if action == "remind_reply":
        _advance_cursor_and_ack()
        draft = str(chosen.get("draft_reply") or "收到，我稍后处理完回复你。")
        nonce = hashlib.sha1(f"vip-reply:{vname}:{last_ts}".encode("utf-8")).hexdigest()[:12]
        item = DecisionItem(
            dedupe_key=f"vip-remind-{nonce}",
            source="vip_radar",
            project=str(chosen.get("project") or "general"),
            action_type="review_only",
            target_chat=vname,
            summary=f"待回{vname}:{str(chosen.get('summary') or '')[:20]}",
            draft_reply=draft,
            priority=1,
            tier="L2",
            risk="low",
        )
        store.upsert_items([item])
        pushed = False
        if notifier is not None and getattr(notifier, "active_channels", None):
            # Push concise safe draft to phone ntfy (zero raw DM plaintext, only redacted label + short reply draft!)
            res = notifier.send_notification(
                f"待回微信：{vname}",
                f"要点：{str(chosen.get('summary') or '')[:26]}\n建议回复：{draft}",
                urgent=True,
                remote_only=True,
            )
            pushed = bool(isinstance(res, dict) and res.get("ok"))
        store.log_usage_event("triage_remind_reply", target=vname, detail=f"idx={idx},pushed={pushed}")
        if pushed:
            return {
                "ok": True,
                "action": "remind_reply",
                "index": idx,
                "vip_name": vname,
                "pushed": True,
                "reply": f"已把给{vname}的短草稿推到手机通知栏，方便时打开微信直接回。",
            }
        return {
            "ok": True,
            "action": "remind_reply",
            "index": idx,
            "vip_name": vname,
            "pushed": False,
            "reply": f"已记下待回复{vname}，建议草稿：{draft}",
        }

    if action == "give_ai":
        _advance_cursor_and_ack()
        proj = str(chosen.get("project") or "general")
        ctx_redacted = str(chosen.get("detail_redacted") or chosen.get("summary") or "")
        nonce = hashlib.sha1(f"vip-t3:{vname}:{last_ts}:{ctx_redacted[:24]}".encode("utf-8")).hexdigest()[:12]
        brief = f"来自VIP「{vname}」动态（已脱敏）：{ctx_redacted}。请只读核查上下文并给出处理方案或排查结论。"
        item = DecisionItem(
            dedupe_key=f"vip-t3-{nonce}",
            source="vip_radar",
            project=proj,
            action_type="t3_task",
            target_chat=vname,
            summary=f"{vname}:{str(chosen.get('summary') or '')[:22]}",
            draft_reply=brief[:180],
            priority=1,
            tier="L2",
            risk="low",
        )
        composed = store.atomic_voice_compose_and_arm(
            item,
            target_status="awaiting_second_confirm",
            exec_status="awaiting_second_confirm",
            exec_note="vip_triage_to_t3",
            channel="glasses_vip_triage",
            voice_event_key=None,
            voice_cursor=None,
        )
        store.log_usage_event("triage_give_ai", target=vname, detail=f"idx={idx},project={proj}")
        if not composed:
            return {"ok": True, "action": "give_ai", "index": idx, "reply": f"第{idx}条（{vname}）的AI任务已登记过，无需重复提交。"}
        cid = int(composed["id"])
        return {
            "ok": True,
            "action": "give_ai",
            "index": idx,
            "decision_id": cid,
            "project": proj,
            "reply": f"已把第{idx}条（{vname}）打包为{proj}的T3任务#{cid}。确认派单请说「确认」，取消请说「取消」。",
        }

    return {"ok": False, "reply": "不支持的分拣动作。"}
