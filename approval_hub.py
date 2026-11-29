"""RayNeo Hub Unified Approval, Triage, Execution Ledger & Callback Hub.

Hardened invariants (GPT Round 1 + Round 2 adversarial closure):
1. Optimistic locking: every confirm/cancel/edit/todo-bind enforces (decision_id, revision, expected_status).
2. Single-transaction atomicity (`BEGIN IMMEDIATE`):
   - Step 1 transitions `pending -> awaiting_second_confirm` directly (never touches `approved`).
   - Step 2 atomically verifies revision/status, reserves daily cap (including cap=0 rejection),
     approves decision, inserts `jobs(state='starting')`, and claims `(epoch, sequence)` if voice-triggered.
   - Remote push atomically claims rows & original-date quota via `push_claims` before HTTP POST,
     with idempotent original-date refund on failure and crash recovery to `outcome_unknown`.
3. Strict interactive voice security: requires BOTH live interactive origin AND explicit trusted `identityBasis`;
   bare `"确认"` binds strictly to `voice_preview_binding` (never global focus hijacked by mobile/Mac).
4. Conditional orphan recovery (`state='starting' AND external_ref=''`), atomic callback claim `(job_id, notify_key)`,
   independent `attention_seq` for repeated `waiting_input`, and independent OpenRayneo `derived_state` retry.
"""
from __future__ import annotations

import argparse
from contextlib import contextmanager
import hashlib
import inspect
import json
import os
import queue
import re
import secrets
import sqlite3
import sys
import threading
import time
import uuid
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Callable, Iterator

from notifier import HubNotifier
from external_sync import (
    DEFAULT_GROK_BUS_REPO,
    build_spoken_brief,
    sync_external_sources,
    write_unified_brief,
)
from openrayneo_client import DEFAULT_ENV_FILE, OpenRayneoClient, OpenRayneoError, get_config
from vip_radar import (
    DEFAULT_VAULT_DECRYPTED_DIR,
    DEFAULT_VIP_RADAR_FILE,
    add_vip_entry,
    handle_vip_triage_action,
    load_vip_radar_config,
    query_missed_vip,
    query_named_vip,
)
from poki_wechat_sender import GuardrailAbort, PokiCLICaller, load_allowlist, send_wechat_guarded
from vscreen_wechat_sender import (
    DEFAULT_VSCREEN_ENV_FILE,
    VScreenClient,
    send_wechat_via_vscreen,
)
from t3_dispatcher import (
    KNOWN_PROJECTS,
    choose_model_route,
    classify_t3_task_mode,
    dispatch_t3_task,
    fetch_t3_thread_status,
    resolve_project_path,
)
from triage_engine import (
    DEFAULT_SWATO_LATEST,
    DecisionItem,
    ingest_lifelog_to_items,
    load_swato_watch_items,
    normalize_action_type,
    refine_with_lan_llm,
)
from voice_resolver import LLM_ALLOWED_VOICE_INTENTS, resolve_chat_target, resolve_voice_intent_with_llm

DEFAULT_DB = Path.home() / ".local" / "share" / "rayneo-hub" / "hub.db"
DEFAULT_OUTBOX = Path.home() / ".local" / "share" / "rayneo-hub" / "approved-actions.jsonl"
DEFAULT_REPORTS_DIR = Path.home() / ".local" / "share" / "rayneo-hub" / "reports"
DEFAULT_DAILY_GLASSES_CAP = 8
DEFAULT_DAILY_T3_CAP = 10
DEFAULT_PREVIEW_DELAY_S = 0.0
POKI_BREAKER_THRESHOLD = 3
NON_INTERACTIVE_EVENT_SOURCES = {"import", "audio_import", "always_on", "always_on_test", "lifelog", "backfill"}
INTERACTIVE_EVENT_SOURCES = {"native", "realtime", "native_wake", "voice_wake", "assistant_native", "interactive", "glasses_native"}
# P0-3 fix: NEVER trust bare 'voiceprint' or 'manual' unconditionally (Bridge can attribute OTHER speakers via both!).
SELF_IDENTITIES = {"native_wake_self", "channel1_default_self"}
TRUSTED_IDENTITIES = SELF_IDENTITIES

HIGH_RISK_REPLY_KEYWORDS = (
    "报价", "价格", "退款", "充值", "扣费", "折扣", "保证", "承诺",
    "合同", "协议", "发票", "打款", "转账", "倍率", "调价", "赔偿", "违约",
)


GROK_DRAFT_MAX_CHARS = 160


def _is_grok_sourced(row: dict[str, Any] | None) -> bool:
    if not row:
        return False
    src = str(row.get("source") or "")
    dk = str(row.get("dedupe_key") or "")
    return src in ("grok_triage", "grok_fallback") or dk.startswith(("grok:", "grok_fallback:"))


def requires_second_confirm(row: dict[str, Any]) -> bool:
    if row.get("action_type") != "wechat_reply":
        return False
    # CC P0-3 + Codex R2: any Grok-sourced (or Grok-fallback) WeChat draft MUST undergo two-step confirmation
    if _is_grok_sourced(row):
        return True
    blob = f"{row.get('summary', '')} {row.get('draft_reply', '')}"
    return any(kw in blob for kw in HIGH_RISK_REPLY_KEYWORDS)


def _parse_daily_t3_cap(env_file: Path) -> int:
    raw = get_config("DAILY_T3_CAP", "", env_file)
    if raw == "":
        return DEFAULT_DAILY_T3_CAP
    try:
        return int(raw)
    except ValueError:
        return DEFAULT_DAILY_T3_CAP


from adapters import get_message_sender_adapter, resolve_active_message_backend
from hub_config import get_known_projects, get_summary_project_aliases
from hub_logging import log_event
from hub_store import (
    HubStore,
    _TxAbort,
    _active_queue,
    _call_status_fetcher,
    _get_focused_row,
)



def _safe_transition(store: HubStore, *args: Any, **kwargs: Any) -> dict[str, Any] | None:
    try:
        return store.transition_status(*args, **kwargs)
    except _TxAbort:
        return None


def _parse_summary_command(stripped: str) -> dict[str, Any] | None:
    low = stripped.lower()
    if any(k in stripped for k in ("会议总结", "会议待办", "会议纪要", "录音待办", "录音总结")) or (
        any(k in stripped for k in ("会议", "录音")) and any(k in stripped for k in ("待办", "总结", "汇总", "事项", "纪要", "安排"))
    ):
        return {"intent": "summary", "scope": "meeting"}
    if "飞书" in stripped and any(k in stripped for k in ("待办", "任务", "事项", "汇总", "总结")):
        return {"intent": "summary", "scope": "feishu"}
    for aliases, canon in get_summary_project_aliases():
        if any(a in low for a in aliases) and any(
            k in stripped for k in ("待办", "进度", "总结", "汇总", "卡点", "日报", "简报", "有什么事", "有哪些事", "情况")
        ):
            return {"intent": "summary", "scope": "project", "project": canon}
    if any(k in stripped for k in ("汇总", "日报", "简报", "待办", "待拍板", "还有什么", "多少条")):
        return {"intent": "summary", "scope": "all"}
    if any(k in stripped for k in ("今日", "今天", "早上", "现在")) and any(
        k in stripped for k in ("总结", "有什么事", "有哪些事", "要做什么", "重点")
    ):
        return {"intent": "summary", "scope": "all"}
    return None


_VIP_INDEX_MAP: dict[str, int] = {
    "1": 1, "一": 1, "2": 2, "二": 2, "两": 2, "3": 3, "三": 3, "4": 4, "四": 4, "5": 5, "五": 5,
}


def _parse_vip_command(stripped: str, *, allow_side_effects: bool = True) -> dict[str, Any] | None:
    if any(
        k in stripped
        for k in ("错过了什么", "错过什么", "错过了啥", "谁找我了", "谁找过我", "刚才谁找我", "有谁找我", "看一下微信", "看看微信消息", "vip动态", "vip消息")
    ):
        return {"intent": "vip_missed"}

    m_named = re.match(
        r"^(?:(?:看看|查一下|查下|看一下|看下|问下|听一下|听下)\s*)?"
        r"([^\s，,。！？!?]{1,14}?)\s*"
        r"(?:刚才|刚刚|今天|最近)?(?:发了什么|发了啥|说了什么|说了啥|有什么消息|有啥消息|有没有找我|找我干嘛|有事吗|有啥事)$",
        stripped,
    )
    if m_named:
        cand = m_named.group(1).strip(" 的")
        if cand and cand not in ("今天", "刚才", "刚刚", "最近", "会议", "录音", "飞书", "微信"):
            return {"intent": "vip_named", "target_spoken": cand}

    if not allow_side_effects:
        return None

    if re.match(r"^(?:全部|全都|全|都)(?:知道了|知悉|看过了|看过啦)$", stripped):
        return {"intent": "vip_triage", "action": "ack_all", "index": None}

    m_triage = re.match(
        r"^(?:(?:第\s*([1-5一二三四五两])\s*条?|([1-5])\s*号|这条|刚才那条)\s*)?"
        r"(知道了|收到知道了|知悉|看过了|看过啦"
        r"|提醒我回复?|我来回|我自己回|自己回|推草稿|发草稿|写草稿|待会回|回头回"
        r"|给\s*ai|交给\s*ai|丢给\s*ai|给\s*t3|交给\s*t3|丢给\s*t3|让\s*ai\s*(?:处理|查|看)|让\s*t3\s*(?:处理|查|看))$",
        stripped,
        flags=re.IGNORECASE,
    )
    if m_triage:
        idx_tok = m_triage.group(1) or m_triage.group(2)
        idx = _VIP_INDEX_MAP.get(idx_tok) if idx_tok else None
        verb = re.sub(r"\s+", "", m_triage.group(3)).lower()
        if verb in ("知道了", "收到知道了", "知悉", "看过了", "看过啦"):
            return {"intent": "vip_triage", "action": "ack", "index": idx}
        if any(k in verb for k in ("ai", "t3")):
            return {"intent": "vip_triage", "action": "give_ai", "index": idx}
        return {"intent": "vip_triage", "action": "remind_reply", "index": idx}
    return None


def parse_voice_command(text: str) -> dict[str, Any]:
    cleaned = text.strip()
    if not cleaned:
        return {"intent": "ignore"}

    # P0-2 fix: detect interrogative/question form BEFORE stripping '?' / '？' so '确认发送 7？' NEVER triggers side effects!
    is_question = cleaned.endswith(("?", "？")) or bool(re.search(r"(?:吗|呢)\s*[?？。!]?$", cleaned))

    # Strip common spoken wake-words / greeting prefixes while preserving original raw text
    stripped = re.sub(
        r"^(?:(?:小雷|你好|嗨|喂|帮我|请)[，,。\s!！]*)+",
        "",
        cleaned,
    ).strip(" ，,。!！?？")
    # Clean natural spoken false-start stutters like '给文给文件传输助手...', '跟跟文件助手...', or '发一，派给T3...'
    stripped = re.sub(r"^(给|向|跟)\1+", r"\1", stripped)
    stripped = re.sub(r"^(?:给|发)[\u4e00-\u9fff]{1,2}[，,\s]*(?=(?:给|派给\s*(?:t3|t三|提三)))", "", stripped, flags=re.IGNORECASE)

    if not stripped or re.search(r"^(?:在吗|在不在|测试|测试一下|听得到吗|试一下)$", stripped):
        return {"intent": "ping", "raw": cleaned}

    if is_question:
        q_vip = _parse_vip_command(stripped, allow_side_effects=False)
        if q_vip is not None:
            return q_vip
        q_sum = _parse_summary_command(stripped)
        if q_sum is not None:
            return q_sum
        return {"intent": "unknown", "raw": cleaned}

    if re.search(r"^(?:退出|退下|结束|结束对话|退出对话|关闭对话|关掉对话|没事了|好了|拜拜|再见)$", stripped):
        return {"intent": "exit_dialog", "raw": cleaned}

    m_read = re.search(
        r"^(?:看全文|展开看|展开全文|长文阅读|滚动查看|提词器看|看详情|看完整结果|展开详情)\s*#?(\d+)?$",
        stripped,
    )
    if m_read:
        return {"intent": "read_full", "id": int(m_read.group(1)) if m_read.group(1) else None}

    # P0-2 fix: check leading negation/dismiss FIRST so '不要确认发送 7', '先别发 7', '不要给小王说周五见' NEVER confirm or compose!
    m_no = re.search(
        r"^(?:先别|暂不|跳过|取消|撤回|忽略|驳回|不要|不用|别发|别|不发|关掉|停)\s*(?:确认发送|二次确认|确定发|确认|发送|发|执行|同意|批准)?\s*#?(\d+)$",
        stripped,
    )
    if m_no:
        return {"intent": "dismiss", "id": int(m_no.group(1))}

    if re.search(r"^(?:先别|暂不)?(?:取消|跳过|不发|别发|不要|忽略|撤回|算了|不要确认发送|不要发送|别确认发送|已完成|做完了|标为完成|已处理)$", stripped):
        return {"intent": "cancel_focused"}

    if re.search(r"^(?:不要|别|不用|不必|先别|暂不|取消|别给|不要给|不要派|别派)", stripped):
        return {"intent": "unknown", "raw": cleaned}

    # P0-2 & P1-12 fix: anchor BOTH T3 dispatch & WeChat compose at sentence head so outer intent owns nested speech!
    m_t3 = re.search(r"^(?:派给\s*(?:t3|t三|提三)|开\s*(?:t3|t三)|开个?任务|让\s*(?:t3|t三|提三))(.+)$", stripped, flags=re.IGNORECASE)
    if m_t3:
        return {"intent": "create_t3_task", "instruction": m_t3.group(1).strip(" ：:,，")}

    m_comp1 = re.search(
        r"^(?:发(?:送)?(?:一?[条个份])?(?:微信|消息)?给)\s*(.+?)\s*[，,:：\s]*(?:内容(?:是|为)|(?:说|讲)(?:(?:一声|一下)(?=[，,：:\s])|一声(?!音))?|回复)\s*[：:，,\s]*(.+)",
        stripped,
    )
    if m_comp1:
        t_cand = m_comp1.group(1).strip(" ，,:：")
        m_cand = m_comp1.group(2).strip(" 。")
        if t_cand and m_cand and m_cand not in ("一声", "一下"):
            return {
                "intent": "compose_wechat",
                "target_spoken": t_cand,
                "message": m_cand,
            }
        return {"intent": "compose_incomplete", "raw": cleaned}

    m_comp2 = re.search(
        r"^(?:给|向|跟)\s*(.+?)\s*(?:(?:发(?:送)?(?:一?[条个份])?(?:微信|消息)?)(?:[，,:：\s]*(?:(?:说|讲)(?:(?:一声|一下)(?=[，,：:\s])|一声(?!音))?|内容(?:是|为))[：:，,\s]*|[：:，,\s]*)|(?:说|讲)(?:(?:一声|一下)(?=[，,：:\s])|一声(?!音))?[：:，,\s]*)(.+)",
        stripped,
    )
    if m_comp2:
        t_cand = m_comp2.group(1).strip(" ，,:：")
        m_cand = m_comp2.group(2).strip(" 。")
        if t_cand and m_cand and m_cand not in ("一声", "一下") and not re.match(r"^(?:一?[条个份])?(?:微信|消息)$", m_cand):
            return {
                "intent": "compose_wechat",
                "target_spoken": t_cand,
                "message": m_cand,
            }
        return {"intent": "compose_incomplete", "raw": cleaned}

    # Full-sentence anchored side-effecting numbered commands (NEVER match substrings inside negation/prose!)
    m_confirm2 = re.search(r"^(?:确认发送|二次确认|确定发)\s*#?(\d+)$", stripped)
    if m_confirm2:
        return {"intent": "confirm_send", "id": int(m_confirm2.group(1))}

    m_revise = re.search(r"^#?(\d+)\s*(?:改成|改为|回复)(.+?)(?:再发|发送|吧)?$", stripped)
    if m_revise:
        return {"intent": "approve", "id": int(m_revise.group(1)), "revised_draft": m_revise.group(2).strip()}

    m_ok = re.search(r"^(?:同意|确认|批准|发送|发|执行|通过)\s*#?(\d+)$", stripped)
    if m_ok:
        return {"intent": "approve", "id": int(m_ok.group(1))}

    if re.search(r"^(?:确认发送|确认|同意|发送|发吧|通过|好的发吧)$", stripped):
        return {"intent": "confirm_focused"}

    vip_cmd = _parse_vip_command(stripped, allow_side_effects=True)
    if vip_cmd is not None:
        return vip_cmd

    sum_cmd = _parse_summary_command(stripped)
    if sum_cmd is not None:
        return sum_cmd

    if re.search(r"^(?:下一条|换一条|看下一条|下一个)$", stripped):
        return {"intent": "next_item"}

    if re.search(r"(?:发(?:送)?(?:一?[条个份])?(?:微信|消息)?给|给.{0,6}发消息)", stripped):
        return {"intent": "compose_incomplete", "raw": cleaned}

    return {"intent": "unknown", "raw": cleaned}


def record_approved_action(decision: dict[str, Any], outbox_path: Path = DEFAULT_OUTBOX) -> dict[str, Any]:
    outbox_path.parent.mkdir(parents=True, exist_ok=True)
    record = {
        "logged_at": datetime.now().isoformat(timespec="seconds"),
        "decision_id": decision["id"],
        "revision": int(decision.get("revision") or 1),
        "tier": decision.get("tier", "L1"),
        "project": decision["project"],
        "action_type": decision["action_type"],
        "target_chat": decision["target_chat"],
        "summary": decision["summary"],
        "draft_reply": decision["draft_reply"],
        "decision_channel": decision["decision_channel"],
        "status": decision["status"],
        "execution_status": decision.get("execution_status") or "",
    }
    fd = os.open(str(outbox_path), os.O_CREAT | os.O_WRONLY | os.O_APPEND, 0o600)
    with os.fdopen(fd, "a", encoding="utf-8") as fh:
        fh.write(json.dumps(record, ensure_ascii=False) + "\n")
    return record


def format_glasses_digest(
    meta: dict[str, Any],
    pending: list[dict[str, Any]],
    *,
    redacted: bool = False,
    for_remote: bool = False,
) -> tuple[str, str]:
    shown = pending[:4]
    title = f"决策清单({len(shown)}条)"
    lines = []
    if meta.get("exists"):
        lines.append(f"Swato 客户{meta.get('urgent_client_count', 0)} 供应{meta.get('urgent_supplier_count', 0)}")
    for row in shown:
        tag = "发" if row["action_type"] == "wechat_reply" else ("T3" if row["action_type"] == "t3_task" else "看")
        # Codex P0-2 + R2 P1-3: NEVER emit Grok or Grok-fallback draft/summary text over public remote push channels!
        if for_remote and _is_grok_sourced(row):
            lines.append(f"#{row['id']}[Grok|{row.get('project', 'general')}] 待核对（请在Mac看板或眼镜确认）")
        elif redacted:
            # P0-5 fix: NEVER leak raw WeChat snippet (summary) to third-party remote push unless PUSH_INCLUDE_DRAFT=1!
            lines.append(f"#{row['id']}[{tag}|{row.get('project', 'general')}] 待核对（点开看详情）")
        else:
            lines.append(f"#{row['id']}[{tag}]{row['target_chat'][:8]}:{row['summary'][:14]}")
    if not lines:
        lines.append("当前无待拍板事项")
    return title, "\n".join(lines)


def _glasses_is_online(client: OpenRayneoClient) -> tuple[bool, dict[str, Any]]:
    try:
        health = client.health()
        online = bool(health.get("ok") and health.get("bleReady") and health.get("rfcommConnected"))
        return online, health
    except Exception as exc:
        return False, {"ok": False, "error": str(exc)}


def _build_remote_actions_for_rows(rows: list[dict[str, Any]], env_file: Path) -> tuple[str, list[dict[str, Any]]]:
    # Codex P0-2 + R2 P1-3: NEVER emit signed confirm/view URLs for Grok or Grok-fallback rows over public ntfy!
    safe_rows = [r for r in rows if not _is_grok_sourced(r)]
    base = get_config("HUB_PUBLIC_BASE_URL", "", env_file)
    secret = get_config("HUB_API_TOKEN", "", env_file)
    if not base or not secret or not safe_rows:
        return "", []
    from hub_server import build_ntfy_actions_for_batch

    return build_ntfy_actions_for_batch(base_url=base, secret=secret, rows=safe_rows)


def _notification_succeeded(resp: Any) -> bool:
    if not isinstance(resp, dict):
        return False
    if "ok" in resp:
        return bool(resp["ok"])
    if "sent" in resp:
        return bool(resp["sent"])
    return True


def _safe_notify(
    client: Any,
    title: str,
    body: str,
    *,
    urgent: bool = False,
    click_url: str = "",
    actions: list[dict[str, Any]] | None = None,
    tags: list[str] | None = None,
    remote_only: bool = False,
) -> dict[str, Any]:
    if client is None:
        return {"ok": False, "skipped": "no_client"}
    try:
        if isinstance(client, HubNotifier):
            if remote_only:
                return client.send_remote_notification(
                    title, body, urgent=urgent, click_url=click_url, actions=actions, tags=tags
                )
            return client.send_notification(
                title, body, urgent=urgent, click_url=click_url, actions=actions, tags=tags
            )
        if remote_only:
            return {"ok": False, "skipped": "no_remote_channel"}
        resp = client.send_notification(title, body)
        return resp if isinstance(resp, dict) else {"ok": True}
    except Exception as exc:
        return {"ok": False, "error": f"{type(exc).__name__}: {exc}"}


def _safe_reply_agent(client: Any, ev: dict[str, Any], text: str, title: str) -> bool:
    try:
        client.reply_agent_event(ev, text, title=title)
        return True
    except Exception as exc:
        print(
            json.dumps(
                {"reply_agent_error": f"{type(exc).__name__}: {exc}", "sequence": ev.get("sequence")},
                ensure_ascii=False,
            ),
            file=sys.stderr,
            flush=True,
        )
        # P1-4 fix: on 409 expired wake round, prefer non-blocking BLE notification (NEVER occupy 0x13 captions session & block next wake!)
        if hasattr(client, "send_notification"):
            try:
                client.send_notification(title, text)
                return True
            except Exception:
                pass
        return False


def _record_hud_auto_stop(store: HubStore | None, hud_res: Any, duration_s: float) -> None:
    """P1-4 fix: persist owned caption (sid, gen, stop_at) in hub.db so watcher closes short-lived CLI HUDs cleanly."""
    if store is None or duration_s <= 0 or not isinstance(hud_res, dict):
        return
    if hud_res.get("channel") == "captions" and hud_res.get("sid"):
        try:
            with store._tx():
                store.set_kv(
                    "hud_auto_stop",
                    json.dumps(
                        {
                            "sid": str(hud_res["sid"]),
                            "gen": secrets.token_hex(6),
                            "stop_at": time.time() + float(duration_s),
                        },
                        ensure_ascii=False,
                    ),
                )
        except Exception:
            pass


def sweep_expired_hud(store: HubStore, client: Any) -> bool:
    """Close any expired Hub-owned caption SID; clear KV ONLY on confirmed stop/404/409 AND matching (sid, gen)."""
    raw = store.get_kv("hud_auto_stop", "")
    if not raw:
        return False
    try:
        obj = json.loads(raw)
        sid = str(obj.get("sid") or "").strip()
        gen = str(obj.get("gen") or "").strip()
        stop_at = float(obj.get("stop_at") or 0.0)
    except Exception:
        store.set_kv("hud_auto_stop", "")
        return False
    if not sid or time.time() < stop_at:
        return False

    stopped_or_gone = False
    if hasattr(client, "stop_caption_sid"):
        try:
            res = client.stop_caption_sid(sid)
            if isinstance(res, dict):
                stopped_or_gone = bool(res.get("stopped")) or int(res.get("status") or 0) in (404, 409)
            else:
                stopped_or_gone = bool(res)
        except Exception:
            stopped_or_gone = False
    if not stopped_or_gone:
        return False

    with store._tx():
        cur_raw = store.get_kv("hud_auto_stop", "")
        try:
            cur_obj = json.loads(cur_raw) if cur_raw else {}
        except Exception:
            cur_obj = {}
        if str(cur_obj.get("sid") or "").strip() == sid and str(cur_obj.get("gen") or "").strip() == gen:
            store.set_kv("hud_auto_stop", "")
    return True


def sync_to_glasses(
    store: HubStore,
    client: Any,
    meta: dict[str, Any],
    max_todos: int = 5,
    push_notification: bool = True,
    include_l1: bool = False,
    daily_cap: int = DEFAULT_DAILY_GLASSES_CAP,
    env_file: Path = DEFAULT_ENV_FILE,
) -> dict[str, Any]:
    tiers = ("L2", "L1") if include_l1 else ("L2",)
    direct_todo_supported = not isinstance(client, HubNotifier) or client.openrayneo_online()

    if direct_todo_supported:
        # P1-13 fix: reuse atomic push_claims quota reservation on direct-glasses path so concurrent syncs NEVER duplicate todos or exceed daily_cap!
        store.recover_stranded_push_claims(older_than_s=60.0)
        pending = store.list_pending(limit=max_todos, tiers=tiers)
        claim_token, batch, capped = store.atomic_claim_remote_push_batch(
            tiers=tiers,
            max_items=max_todos,
            daily_cap=daily_cap,
        )
        pushed_todos: list[dict[str, Any]] = []
        succeeded_ids: list[int] = []
        unknown_ids: list[int] = []
        add_todo_accepts_req_id = False
        try:
            sig = inspect.signature(client.add_todo)
            add_todo_accepts_req_id = "request_id" in sig.parameters or any(
                p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values()
            )
        except (TypeError, ValueError):
            add_todo_accepts_req_id = False

        if batch and claim_token:
            for row in batch:
                did = int(row["id"])
                rev = int(row.get("revision") or 1)
                req_id = f"hub-todo-{did}-r{rev}"
                item = DecisionItem(
                    dedupe_key=row["dedupe_key"],
                    source=row["source"],
                    project=row["project"],
                    action_type=row["action_type"],
                    target_chat=row["target_chat"],
                    summary=row["summary"],
                    draft_reply=row["draft_reply"],
                    priority=row["priority"],
                    tier=row.get("tier", "L1"),
                    risk=row["risk"],
                )
                try:
                    if add_todo_accepts_req_id:
                        res = client.add_todo(item.glasses_todo_title(did), important=(row.get("tier") == "L2"), request_id=req_id)
                    else:
                        res = client.add_todo(item.glasses_todo_title(did), important=(row.get("tier") == "L2"))
                except OpenRayneoError:
                    # Definite HTTP rejection from Bridge -> eligible for quota refund
                    continue
                except Exception:
                    # Transport timeout / unknown delivery -> DO NOT refund quota or double-create!
                    store.mark_direct_todo_unknown(claim_token, did)
                    unknown_ids.append(did)
                    continue
                event_id = str(res.get("eventID") or res.get("id") or "") if isinstance(res, dict) else ""
                is_uncertain = isinstance(res, dict) and (
                    res.get("readBack") is False or str(res.get("status") or "").strip().lower() == "outcome_unknown"
                )
                if is_uncertain:
                    store.mark_direct_todo_unknown(claim_token, did, event_id=event_id)
                    unknown_ids.append(did)
                elif event_id:
                    store.finalize_direct_todo_claim(claim_token, did, event_id)
                    succeeded_ids.append(did)
                    pushed_todos.append({"decision_id": did, "eventID": event_id, "tier": row.get("tier")})
            store.complete_direct_todo_batch_claim(claim_token, succeeded_ids, unknown_ids=unknown_ids)

        notif_ok = False
        if push_notification and pushed_todos:
            # P0-5 + Codex P0-2 fix: if client is HubNotifier (which also pushes remotely), respect PUSH_INCLUDE_DRAFT & Grok redaction!
            has_remote = isinstance(client, HubNotifier) and client.has_remote_push
            redacted_direct = isinstance(client, HubNotifier) and get_config("PUSH_INCLUDE_DRAFT", "", env_file) != "1"
            title, body = format_glasses_digest(meta, batch[:4], redacted=redacted_direct, for_remote=has_remote)
            notif_ok = _notification_succeeded(_safe_notify(client, title, body))
        return {
            "eligible_pending": len(pending),
            "pushed_todos": pushed_todos,
            "pushed_via_notify": [],
            "notification_sent": notif_ok,
            "daily_push_count": store.daily_push_count(),
            "daily_cap": daily_cap,
            "capped": capped,
        }

    # Route A (Android ntfy / Webhook / Bark): recover stranded claims, then atomic push_claims -> send -> finalize or original-date refund!
    store.recover_stranded_push_claims(older_than_s=60.0)
    pending = store.list_pending(limit=max_todos, tiers=tiers)
    if not push_notification:
        return {
            "eligible_pending": len(pending),
            "pushed_todos": [],
            "pushed_via_notify": [],
            "notification_sent": False,
            "daily_push_count": store.daily_push_count(),
            "daily_cap": daily_cap,
            "capped": False,
        }

    claim_token, batch, capped = store.atomic_claim_remote_push_batch(
        tiers=tiers,
        max_items=max_todos,
        daily_cap=daily_cap,
    )
    if not batch:
        return {
            "eligible_pending": len(pending),
            "pushed_todos": [],
            "pushed_via_notify": [],
            "notification_sent": False,
            "daily_push_count": store.daily_push_count(),
            "daily_cap": daily_cap,
            "capped": capped,
        }

    redacted = get_config("PUSH_INCLUDE_DRAFT", "", env_file) != "1"
    title, body = format_glasses_digest(meta, batch, redacted=redacted, for_remote=True)
    click_url, actions = _build_remote_actions_for_rows(batch, env_file)

    notif = _safe_notify(
        client,
        title,
        body,
        urgent=any(r.get("tier") == "L2" for r in batch),
        click_url=click_url,
        actions=actions or None,
    )
    notif_ok = _notification_succeeded(notif)
    pushed_ids: list[int] = []
    if notif_ok:
        pushed_ids = [int(r["id"]) for r in batch]
        store.finalize_remote_push_claim(claim_token, pushed_ids)
    else:
        store.release_remote_push_claim(claim_token)

    return {
        "eligible_pending": len(pending),
        "pushed_todos": [],
        "pushed_via_notify": pushed_ids,
        "notification_sent": notif_ok,
        "delivery": notif,
        "daily_push_count": store.daily_push_count(),
        "daily_cap": daily_cap,
        "capped": capped,
    }


def _notify_hud(client: Any, title: str, body: str, duration_s: float = 15.0, *, store: HubStore | None = None) -> None:
    if hasattr(client, "show_hud_overlay"):
        try:
            hud_res = client.show_hud_overlay(title, body, duration_s=duration_s)
            _record_hud_auto_stop(store, hud_res, duration_s)
        except Exception:
            pass
    else:
        _safe_notify(client, title, body)


def _todo_title_matches_decision(todo_obj: dict[str, Any], decision_id: int) -> bool:
    title = str(todo_obj.get("title") or "").strip()
    if not title:
        return True
    return bool(re.search(rf"#{decision_id}(?:\D|$)", title))


def _human_voice_status(status: str | None) -> str:
    mapping = {
        "sent_and_audited": "已发送并留底",
        "sent_poki": "已发送并留底",
        "dispatched": "已派给 T3",
        "dispatched_t3": "已派给 T3",
        "reviewed": "已归档已阅",
        "blocked_allowlist": "不在代发白名单，已拦截",
        "needs_project": "未识别目标项目，请在看板选项目",
        "t3_daily_capped": "今日 T3 派单已达上限",
        "t3_disabled": "未开启 T3 派单",
        "degraded_circuit_open": "微信代发已熔断，请手动核对",
        "degraded_manual_draft": "代发异常，请看手机核对",
        "outcome_unknown": "结果未知，请看手机核对，不要重复发",
        "failed": "执行失败，请查看详情",
        "staged_no_poki_device": "已保存草稿（未配置代发手机）",
    }
    key = str(status or "").strip()
    return mapping.get(key, "已处理")


def _cleanup_decision_todos(client: Any, row: dict[str, Any] | None) -> None:
    if client is None or not row:
        return
    for col in ("glasses_todo_id", "glasses_confirm_todo_id"):
        val = str(row.get(col) or "")
        if val and not val.startswith(("push-", "claiming-", "todo-unknown-")):
            try:
                client.delete_todo(val)
            except Exception:
                pass


def _notify_job_terminal_outcome(
    store: HubStore,
    notifier: Any,
    local_glasses: Any,
    job: dict[str, Any],
    row: dict[str, Any] | None,
    *,
    env_file: Path = DEFAULT_ENV_FILE,
) -> bool:
    """Unified, deduplicated notification for Poki/T3 terminal or outcome_unknown jobs (notification only, never steals captions HUD)."""
    jid = int(job["id"])
    did = int(job["decision_id"])
    state = str(job.get("state") or "")
    if state not in ("done", "failed", "outcome_unknown"):
        return False
    cur_ver = int(job.get("version") or 1)
    notify_key = state
    if str(job.get("callback_sent_state") or "") == notify_key:
        return False
    claim_tok = store.atomic_claim_job_callback(
        jid,
        notify_key,
        expected_state=state,
        expected_version=cur_ver,
    )
    if not claim_tok:
        return False

    is_grok_item = _is_grok_sourced(row)
    include_draft = (not is_grok_item) and (get_config("PUSH_INCLUDE_DRAFT", "", env_file) == "1")
    executor = str(job.get("executor") or "")
    target = str((row or {}).get("target_chat") or "")
    draft = str((row or {}).get("draft_reply") or "")
    project = str((row or {}).get("project") or "T3")
    err_txt = str(job.get("error_text") or "")

    if state == "done" and executor == "poki_wechat":
        title = f"✓ 微信已代发 #{did}"
        local_body = f"对象:{target[:14]}\n内容:{draft[:36]}"
        remote_body = local_body if include_draft else f"#{did} 已代发完成并截屏留底"
        # Use priority=4 (ntfy-high) so Android phone pops the banner & mirrors it to RayNeo glasses!
        urgent = True
    elif state == "outcome_unknown":
        title = f"⚠️ 执行结果未知 #{did}"
        local_body = f"✗ #{did} 结果未知，请看手机核对，不要重复发"
        remote_body = local_body
        urgent = True
    else:
        if "queued_expired" in err_txt:
            reason_cn = "排队超时已取消，未发送"
        elif "NOT in allowlist" in err_txt:
            reason_cn = "不在代发白名单，未发送"
        elif "breaker" in err_txt or "circuit" in err_txt:
            reason_cn = "代发熔断保护，未发送"
        elif executor == "t3_code":
            reason_cn = f"T3派单失败（{project}）"
        else:
            reason_cn = "未发送/执行失败，请查看手机"
        title = f"✗ 执行失败 #{did}"
        local_body = f"#{did} {reason_cn}"
        remote_body = local_body if (include_draft or executor != "poki_wechat") else f"#{did} 未发送/执行失败，请点开核对"
        urgent = True

    any_ok = False
    # 1. Direct local glasses notification (fast non-blocking BLE notification, never locks captions!)
    direct = local_glasses
    if direct is None and isinstance(notifier, HubNotifier) and notifier.openrayneo_online():
        direct = notifier._openrayneo
    elif direct is None and notifier is not None and not isinstance(notifier, HubNotifier):
        direct = notifier
    if direct is not None and hasattr(direct, "send_notification"):
        try:
            direct.send_notification(title, local_body)
            any_ok = True
        except Exception:
            pass
    # 2. Remote phone push (ntfy / Bark / Webhook), strictly redacted when PUSH_INCLUDE_DRAFT != 1
    if isinstance(notifier, HubNotifier) and notifier.has_remote_push:
        r_res = _safe_notify(notifier, title, remote_body, urgent=urgent, remote_only=True)
        if _notification_succeeded(r_res):
            any_ok = True

    if any_ok:
        store.mark_job_callback_sent(jid, notify_key, claim_token=claim_tok, expected_state=state, expected_version=cur_ver)
    else:
        store.release_job_callback_claim(jid, notify_key, claim_token=claim_tok)
    return any_ok


def _is_vscreen_wechat_backend(device: str | None, env_file: Path = DEFAULT_ENV_FILE) -> bool:
    return resolve_active_message_backend(device, env_file) == "vscreen"


def resolve_wechat_sender_device(explicit_device: str | None = None, env_file: Path = DEFAULT_ENV_FILE) -> str | None:
    """Resolve active outbound messaging device via the registered MessageSenderAdapter."""
    adapter = get_message_sender_adapter(explicit_device, env_file)
    return adapter.resolve_device(explicit_device, env_file)


def _run_poki_job(
    store: HubStore,
    *,
    job: dict[str, Any],
    updated_row: dict[str, Any],
    client: Any,
    local_glasses: Any = None,
    poki_device: str,
    poki_sender: Callable[..., dict[str, Any]] = send_wechat_guarded,
    poki_caller_factory: Callable[[], Any] = PokiCLICaller,
    env_file: Path = DEFAULT_ENV_FILE,
    settle_s: float = 0.5,
    total_deadline_s: float = 90.0,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Execute one claimed `poki_wechat` job (via Agent-VScreen or Poki MCP), update DB truthfully, and send ONE receipt."""
    jid = int(job["id"])
    did = int(updated_row["id"])
    target = str(updated_row["target_chat"]).strip()
    adapter = get_message_sender_adapter(poki_device, env_file)
    use_vscreen = (poki_sender is send_wechat_guarded) and adapter.name == "vscreen"
    use_custom_adapter = (poki_sender is send_wechat_guarded) and adapter.name not in ("vscreen", "poki")
    if use_vscreen:
        send_kwargs: dict[str, Any] = {
            "device": poki_device if poki_device.lower().startswith("vscreen") else (adapter.resolve_device(None, env_file) or "vscreen:default"),
            "target_chat": target,
            "message": str(updated_row["draft_reply"]),
            "glasses_client": None,
            "settle_s": min(settle_s, 0.4),
            "total_deadline_s": total_deadline_s,
        }
    else:
        send_kwargs = {
            "device": poki_device,
            "target_chat": target,
            "message": str(updated_row["draft_reply"]),
            "call_tool": poki_caller_factory(),
            # Unified notification path: pass glasses_client=None so executor sends strictly ONE receipt (zero duplicates & P0-5 safe)!
            "glasses_client": None,
            "settle_s": settle_s,
        }
        try:
            sig = inspect.signature(poki_sender)
            if "total_deadline_s" in sig.parameters or any(p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values()):
                send_kwargs["total_deadline_s"] = total_deadline_s
        except (TypeError, ValueError):
            pass

    try:
        if use_vscreen:
            res = send_wechat_via_vscreen(**send_kwargs)
        elif use_custom_adapter:
            res = adapter.send(
                device=poki_device,
                target_chat=target,
                message=str(updated_row["draft_reply"]),
                settle_s=settle_s,
                total_deadline_s=total_deadline_s,
                call_tool_factory=poki_caller_factory,
            )
        else:
            res = poki_sender(**send_kwargs)
        audit_path = str(res.get("audit_screenshot", ""))
        summary_msg = adapter.sent_summary if (use_vscreen or use_custom_adapter) else "已在手机点击发送并截屏留底"
        done_job = store.update_job(jid, state="done", external_ref=audit_path, result_summary=summary_msg) or job
        store.record_poki_outcome(ok=True)
        final_row = store.set_execution_result(did, "sent_poki", audit_path) or updated_row
        _cleanup_decision_todos(local_glasses or client, final_row)
        _notify_job_terminal_outcome(store, client, local_glasses, done_job, final_row, env_file=env_file)
        return {**res, "job_id": jid}, final_row
    except GuardrailAbort as exc:
        if "NOT in allowlist" in str(exc):
            f_job = store.update_job(jid, state="failed", error_text=str(exc)) or job
            final_row = store.set_execution_result(did, "blocked_allowlist", str(exc)) or updated_row
            _cleanup_decision_todos(local_glasses or client, final_row)
            _notify_job_terminal_outcome(store, client, local_glasses, f_job, final_row, env_file=env_file)
            return {"status": "blocked_allowlist", "reason": str(exc)}, final_row
        cnt, opened = store.record_poki_outcome(ok=False)
        is_definite_abort = (
            "total_deadline_s" in str(exc)
            or "aborted before send" in str(exc)
            or "aborting before send" in str(exc)
            or "APP_IN_USE" in str(exc)
            or "BUSY:" in str(exc)
        )
        j_state = "failed" if is_definite_abort else "outcome_unknown"
        f_job = store.update_job(jid, state=j_state, error_text=str(exc)) or job
        final_row = store.set_execution_result(did, "degraded_manual_draft", str(exc)) or updated_row
        _cleanup_decision_todos(local_glasses or client, final_row)
        _notify_job_terminal_outcome(store, client, local_glasses, f_job, final_row, env_file=env_file)
        return {"status": "degraded_manual_draft", "failures": cnt, "breaker_open": opened, "reason": str(exc)}, final_row
    except Exception as exc:
        log_event("error", "executor", "message_send_unexpected_error", exc=exc, meta={"job_id": jid, "decision_id": did})
        cnt, opened = store.record_poki_outcome(ok=False)
        f_job = store.update_job(jid, state="outcome_unknown", error_text=str(exc)) or job
        final_row = store.set_execution_result(did, "outcome_unknown", str(exc)) or updated_row
        _cleanup_decision_todos(local_glasses or client, final_row)
        _notify_job_terminal_outcome(store, client, local_glasses, f_job, final_row, env_file=env_file)
        return {"status": "outcome_unknown", "failures": cnt, "breaker_open": opened, "reason": str(exc)}, final_row


def _run_t3_job(
    store: HubStore,
    *,
    job: dict[str, Any],
    updated_row: dict[str, Any],
    client: Any,
    local_glasses: Any = None,
    proj_name: str,
    channel: str,
    t3_dispatcher: Callable[..., dict[str, Any]] = dispatch_t3_task,
    env_file: Path = DEFAULT_ENV_FILE,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Execute one claimed `t3_code` job, update sticky thread/run_id, clean up todos, and notify truthfully on dispatch or failure."""
    jid = int(job["id"])
    did = int(updated_row["id"])
    day = str(job.get("created_at") or datetime.now().isoformat())[:10]
    include_draft_in_push = get_config("PUSH_INCLUDE_DRAFT", "", env_file) == "1"

    combined_exec = f"{updated_row['summary']} {updated_row['draft_reply']}"
    exec_mode = classify_t3_task_mode(combined_exec)
    exec_provider, exec_model, exec_options = choose_model_route(combined_exec, env_file=env_file)
    opt_sig = "&".join(sorted(exec_options))
    model_sig = f"{exec_provider}/{exec_model}|{opt_sig}"
    reuse_tid = (
        store.atomic_claim_sticky_ops_thread(proj_name, jid, expected_model=model_sig)
        if exec_mode == "readonly_ops"
        else ""
    )

    dispatch_kwargs: dict[str, Any] = {
        "project": proj_name,
        "summary": str(updated_row["summary"]),
        "instruction": str(updated_row["draft_reply"]),
        "source_note": f"RayNeo Hub #{did} ({updated_row.get('source')}/{channel})",
    }
    if t3_dispatcher is dispatch_t3_task:
        dispatch_kwargs["reuse_thread_id"] = reuse_tid
        dispatch_kwargs["env_file"] = env_file

    res = t3_dispatcher(**dispatch_kwargs)
    if res.get("status") == "dispatched" and res.get("thread_id"):
        tid = str(res["thread_id"])
        link = str(res.get("link") or "")
        run_id = str(res.get("run_id") or "")
        if run_id:
            store.set_kv(f"job_run_id:{jid}", run_id)
        elif bool(res.get("reused_thread")):
            store.set_kv(f"job_run_id:{jid}", "__unknown__")
        if exec_mode == "readonly_ops":
            store.record_sticky_ops_thread(
                proj_name,
                tid,
                model_sig=model_sig,
                link=link,
                reused=bool(res.get("reused_thread")),
                busy_job_id=jid,
            )
        store.update_job(jid, state="running", external_ref=tid, external_url=link)
        final_row = store.set_execution_result(did, "dispatched_t3", tid) or updated_row
        _cleanup_decision_todos(local_glasses or client, final_row)
        reused_tag = "复用线程" if res.get("reused_thread") else "新线程"
        # CC P0 fix: notify via lightweight notification only (NO 10s captions HUD during voice flow so next wake never hits 409!)
        _safe_notify(
            client,
            f"✓ T3已开线程 #{did}",
            f"项目:{res['project']} | {reused_tag}" if (isinstance(client, HubNotifier) and not include_draft_in_push) else f"项目:{res['project']} | {reused_tag} | {updated_row['summary'][:24]}",
            click_url=link,
        )
    elif res.get("status") == "outcome_unknown":
        if reuse_tid:
            store.record_sticky_ops_thread(proj_name, "", model_sig="", link="", reused=False, busy_job_id=0)
        f_job = store.update_job(jid, state="outcome_unknown", error_text=str(res.get("error", ""))) or job
        final_row = store.set_execution_result(did, "t3_outcome_unknown", str(res.get("error", ""))) or updated_row
        _cleanup_decision_todos(local_glasses or client, final_row)
        _notify_job_terminal_outcome(store, client, local_glasses, f_job, final_row, env_file=env_file)
    else:
        if reuse_tid:
            store.release_sticky_ops_thread(proj_name, jid)
        store.release_t3_slot(day)
        f_job = store.update_job(jid, state="failed", error_text=str(res.get("error", ""))) or job
        final_row = store.set_execution_result(did, "t3_failed", str(res.get("error", ""))) or updated_row
        _cleanup_decision_todos(local_glasses or client, final_row)
        _notify_job_terminal_outcome(store, client, local_glasses, f_job, final_row, env_file=env_file)
    return {**res, "job_id": jid}, final_row


def execute_queued_job(
    store: HubStore,
    notifier: Any,
    local_glasses: Any = None,
    job_id: int | None = None,
    *,
    poki_device: str | None = None,
    poki_sender: Callable[..., dict[str, Any]] = send_wechat_guarded,
    poki_caller_factory: Callable[[], Any] = PokiCLICaller,
    t3_dispatcher: Callable[..., dict[str, Any]] = dispatch_t3_task,
    env_file: Path = DEFAULT_ENV_FILE,
    max_queue_age_s: float = 120.0,
) -> dict[str, Any]:
    """Claim and run one queued background job (`rayneo-executor` worker entry point)."""
    status, job = store.claim_queued_job(job_id, max_age_s=max_queue_age_s)
    if not job:
        return {"status": status}
    jid = int(job["id"])
    did = int(job["decision_id"])
    row = store.get_decision(did)
    if status in ("expired", "invalidated"):
        _cleanup_decision_todos(local_glasses or notifier, row)
        _notify_job_terminal_outcome(store, notifier, local_glasses, job, row, env_file=env_file)
        return {"status": status, "job_id": jid, "decision_id": did}

    executor = str(job.get("executor") or "")
    if executor == "poki_wechat":
        if store.is_poki_breaker_open():
            f_job = store.update_job(jid, state="failed", error_text="poki_circuit_breaker_open") or job
            final_row = store.set_execution_result(did, "degraded_circuit_open", "poki_consecutive_failures>=3") or row
            _notify_job_terminal_outcome(store, notifier, local_glasses, f_job, final_row, env_file=env_file)
            return {"status": "degraded_circuit_open", "job_id": jid, "decision_id": did}
        dev = (resolve_wechat_sender_device(poki_device, env_file) or "").strip()
        if not dev or not row:
            f_job = store.update_job(jid, state="failed", error_text="missing_poki_device_or_row") or job
            _notify_job_terminal_outcome(store, notifier, local_glasses, f_job, row, env_file=env_file)
            return {"status": "failed", "job_id": jid, "decision_id": did}
        res, _ = _run_poki_job(
            store,
            job=job,
            updated_row=row,
            client=notifier,
            local_glasses=local_glasses,
            poki_device=dev,
            poki_sender=poki_sender,
            poki_caller_factory=poki_caller_factory,
            env_file=env_file,
        )
        return {"status": "executed", "executor": executor, "job_id": jid, "decision_id": did, "result": res}

    if executor == "t3_code":
        if not row:
            f_job = store.update_job(jid, state="failed", error_text="missing_decision_row") or job
            _notify_job_terminal_outcome(store, notifier, local_glasses, f_job, row, env_file=env_file)
            return {"status": "failed", "job_id": jid, "decision_id": did}
        proj_name, proj_path = resolve_project_path(str(row["project"]), f"{row['summary']} {row['draft_reply']}")
        if not proj_name or not proj_path:
            day = str(job.get("created_at") or datetime.now().isoformat())[:10]
            store.release_t3_slot(day)
            f_job = store.update_job(jid, state="failed", error_text="project_unresolved") or job
            final_row = store.set_execution_result(did, "needs_project", "目标项目未明确") or row
            _notify_job_terminal_outcome(store, notifier, local_glasses, f_job, final_row, env_file=env_file)
            return {"status": "needs_project", "job_id": jid, "decision_id": did}
        res, _ = _run_t3_job(
            store,
            job=job,
            updated_row=row,
            client=notifier,
            local_glasses=local_glasses,
            proj_name=proj_name,
            channel=str(row.get("decision_channel") or "glasses_voice"),
            t3_dispatcher=t3_dispatcher,
            env_file=env_file,
        )
        return {"status": "executed", "executor": executor, "job_id": jid, "decision_id": did, "result": res}

    return {"status": "unsupported_executor", "job_id": jid}


def _execute_confirm_step(
    store: HubStore,
    row: dict[str, Any],
    client: Any,
    *,
    is_second_confirm: bool,
    channel: str,
    poki_device: str | None,
    enable_t3: bool,
    poki_sender: Callable[..., dict[str, Any]] = send_wechat_guarded,
    poki_caller_factory: Callable[[], Any] = PokiCLICaller,
    t3_dispatcher: Callable[..., dict[str, Any]] = dispatch_t3_task,
    env_file: Path = DEFAULT_ENV_FILE,
    voice_event_key: tuple[str, int] | None = None,
    voice_cursor: int | None = None,
    revised_draft: str | None = None,
    enqueue_execution: Callable[[int], None] | None = None,
) -> tuple[dict[str, Any], dict[str, Any] | None]:
    """Returns (dispatch_result, exact_tx_row_snapshot)."""
    action = normalize_action_type(str(row.get("action_type") or "review_only"))
    did = int(row["id"])
    rev = int(row.get("revision") or 1)
    include_draft_in_push = get_config("PUSH_INCLUDE_DRAFT", "", env_file) == "1"
    is_voice = channel.startswith("glasses_voice")
    clean_revised = revised_draft.strip() if revised_draft is not None else None
    if revised_draft is not None and not clean_revised:
        return {"status": "empty_draft"}, None

    # --- 1. review_only ---
    if action == "review_only":
        updated = _safe_transition(
            store, did, ("pending", "awaiting_second_confirm"), "approved", channel,
            expected_revision=rev, new_draft=clean_revised, exec_status="reviewed", exec_note="人工已阅归档",
            voice_event_key=voice_event_key, voice_cursor=voice_cursor,
            voice_binding_mode="clear" if is_voice else "none",
        )
        if not updated:
            return {"status": "conflict_retry"}, None
        return {"status": "reviewed"}, updated

    # --- 2. wechat_reply ---
    if action == "wechat_reply":
        # CC P0-3 + Codex R3: enforce 160-char HUD-preview cap BEFORE any state-mutating branch (incl. no-device / allowlist)!
        if _is_grok_sourced(row) and clean_revised is not None and len(clean_revised) > GROK_DRAFT_MAX_CHARS:
            return {"status": "draft_reply_too_long", "max_chars": GROK_DRAFT_MAX_CHARS}, row

        if not poki_device:
            staged = _safe_transition(
                store, did, ("pending", "awaiting_second_confirm"), "approved", channel,
                expected_revision=rev,
                new_draft=clean_revised,
                exec_status="staged_no_poki_device",
                exec_note="POKI_DEVICE_ID未配置，仅保存草稿",
                voice_event_key=voice_event_key, voice_cursor=voice_cursor,
                voice_binding_mode="clear" if is_voice else "none",
            )
            if not staged:
                return {"status": "conflict_retry"}, None
            return {"status": "staged_no_poki_device", "reason": "poki_device_not_configured"}, staged

        target = str(row["target_chat"]).strip()
        target_short = target[:12]
        allowlist = load_allowlist()
        if target not in allowlist:
            reason = f"Target {target!r} is NOT in allowlist ({sorted(allowlist)})."
            blocked = _safe_transition(
                store, did, ("pending", "awaiting_second_confirm"), "approved", channel,
                expected_revision=rev,
                new_draft=clean_revised,
                exec_status="blocked_allowlist",
                exec_note=reason,
                voice_event_key=voice_event_key, voice_cursor=voice_cursor,
                voice_binding_mode="clear" if is_voice else "none",
            )
            if not blocked:
                return {"status": "conflict_retry"}, None
            _safe_notify(client, f"未在白名单 #{did}", "目标未授权代发，请手动回复")
            return {"status": "blocked_allowlist", "reason": reason}, blocked

        if not is_second_confirm or clean_revised is not None:
            eval_row = {**row, "draft_reply": clean_revised} if clean_revised is not None else row
            is_high_risk = requires_second_confirm(eval_row)
            expected_from = ("pending", "awaiting_second_confirm") if clean_revised is not None else ("pending",)
            # P1-10 fix: enqueue mobile Step-2 push atomically in the SAME TX as status -> awaiting_second_confirm!
            s2_payload: dict[str, Any] | None = None
            if channel.startswith("mobile") and isinstance(client, HubNotifier) and client.has_remote_push:
                is_grok_item = _is_grok_sourced(row)
                draft_preview = str(clean_revised if clean_revised is not None else row["draft_reply"])
                s2_payload = {
                    "title": (
                        f"Grok 待二次确认 #{did}"
                        if is_grok_item
                        else f"{'⚠️高危二次确认' if is_high_risk else '请二次确认发'} #{did}"
                    ),
                    "body": (
                        f"#{did} 已进入二次确认，请在 Mac 看板或眼镜语音核对全文后确认"
                        if is_grok_item
                        else (draft_preview[:120] if include_draft_in_push else f"#{did} 已进入二次确认，点开核对全文后发出")
                    ),
                    "urgent": True,
                }
            armed = _safe_transition(
                store, did, expected_from, "awaiting_second_confirm", channel,
                expected_revision=rev,
                new_draft=clean_revised,
                exec_status="awaiting_second_confirm",
                exec_note="high_risk_keyword_guard" if is_high_risk else "draft_preview_confirm",
                voice_event_key=voice_event_key, voice_cursor=voice_cursor,
                voice_binding_mode="self" if is_voice else "none",
                step2_push_payload=s2_payload,
            )
            if not armed:
                return {"status": "conflict_retry"}, None
            armed_rev = int(armed.get("revision") or rev)
            todo_prefix = "⚠️高危确认发" if is_high_risk else "✓确认发"
            cid = ""
            try:
                todo_res = client.add_todo(f"{todo_prefix} #{did}:{target_short}", important=True)
                cid = str(todo_res.get("eventID") or todo_res.get("id") or "")
            except Exception:
                cid = ""
            if cid:
                # Blocker #5: verify (awaiting_second_confirm AND revision == armed_rev); delete orphaned todo if stale!
                if not store.attach_confirm_todo(did, cid, expected_revision=armed_rev):
                    try:
                        client.delete_todo(cid)
                    except Exception:
                        pass
                    return {"status": "stale_revision"}, None
                armed["glasses_confirm_todo_id"] = cid
            hud_title = f"{'⚠️高危原文核对' if is_high_risk else '待发原文预览'} #{did}→{target_short}"
            hud_body = f"{str(armed['draft_reply'])[:160]}\n【核对无误请二次确认 #{did}｜取消直接跳过】"
            _notify_hud(client, hud_title, hud_body, duration_s=20.0, store=store)
            if s2_payload is not None:
                deliver_pending_step2_pushes(store, client, env_file, only_decision_id=did)
            return {"status": "awaiting_second_confirm", "high_risk": is_high_risk, "confirm_todo_id": cid}, armed

        if store.is_poki_breaker_open():
            store.set_execution_result(did, "degraded_circuit_open", "poki_consecutive_failures>=3")
            return {"status": "degraded_circuit_open", "reason": "poki_consecutive_failures>=3"}, row

        tx_status, updated_row, job = store.atomic_step2_approve_and_create_job(
            decision_id=did,
            expected_revision=rev,
            channel=channel,
            executor="poki_wechat",
            voice_event_key=voice_event_key,
            voice_cursor=voice_cursor,
            clear_voice_binding=is_voice,
            initial_state="queued" if enqueue_execution is not None else "starting",
        )
        if tx_status != "ok" or not updated_row or not job:
            return {"status": tx_status, "job_id": job.get("id") if job else None}, updated_row

        if enqueue_execution is not None:
            enqueue_execution(int(job["id"]))
            return {"status": "queued_async", "executor": "poki_wechat", "job_id": int(job["id"])}, updated_row

        return _run_poki_job(
            store,
            job=job,
            updated_row=updated_row,
            client=client,
            poki_device=poki_device,
            poki_sender=poki_sender,
            poki_caller_factory=poki_caller_factory,
            env_file=env_file,
        )

    # --- 3. Unified t3_task ---
    if action == "t3_task":
        if not enable_t3:
            store.set_execution_result(did, "t3_disabled", "未开启 --enable-t3，未派发")
            return {"status": "t3_disabled", "reason": "enable_t3_flag_is_false"}, row

        eff_draft = clean_revised if clean_revised is not None else str(row["draft_reply"])
        proj_name, proj_path = resolve_project_path(str(row["project"]), f"{row['summary']} {eff_draft}")
        if not proj_name or not proj_path:
            store.set_execution_result(did, "needs_project", "目标项目未明确，请在看板选择项目后再确认")
            return {"status": "needs_project", "reason": "project_unresolved"}, row

        if not is_second_confirm or clean_revised is not None:
            combined_t3 = f"{row['summary']} {eff_draft}"
            t3_mode = classify_t3_task_mode(combined_t3)
            provider, model, _ = choose_model_route(combined_t3, env_file=env_file)
            mode_label = "只读复用" if t3_mode == "readonly_ops" else "独立worktree"
            expected_from = ("pending", "awaiting_second_confirm") if clean_revised is not None else ("pending",)
            s2_t3_payload: dict[str, Any] | None = None
            if channel.startswith("mobile") and isinstance(client, HubNotifier) and client.has_remote_push:
                s2_t3_body = (
                    f"{str(row['summary'])[:28]}｜{model}({mode_label})"
                    if include_draft_in_push
                    else f"#{did} ({proj_name})｜{model}({mode_label})，点开核对后派单"
                )
                s2_t3_payload = {
                    "title": f"请二次确认派T3 #{did} ({proj_name})",
                    "body": s2_t3_body,
                    "urgent": True,
                }
            armed = _safe_transition(
                store, did, expected_from, "awaiting_second_confirm", channel,
                expected_revision=rev,
                new_draft=clean_revised,
                exec_status="awaiting_second_confirm",
                exec_note=f"t3_preview:{proj_name}:{model}:{t3_mode}",
                voice_event_key=voice_event_key, voice_cursor=voice_cursor,
                voice_binding_mode="self" if is_voice else "none",
                step2_push_payload=s2_t3_payload,
            )
            if not armed:
                return {"status": "conflict_retry"}, None
            armed_rev = int(armed.get("revision") or rev)
            cid = ""
            try:
                todo_res = client.add_todo(f"✓确认派T3 #{did}:{proj_name}", important=True)
                cid = str(todo_res.get("eventID") or todo_res.get("id") or "")
            except Exception:
                cid = ""
            if cid:
                if not store.attach_confirm_todo(did, cid, expected_revision=armed_rev):
                    try:
                        client.delete_todo(cid)
                    except Exception:
                        pass
                    return {"status": "stale_revision"}, None
                armed["glasses_confirm_todo_id"] = cid
            _notify_hud(
                client,
                f"T3 派单核对 #{did}→{proj_name}",
                f"模型：{model}（{mode_label}）\n任务：{str(armed['draft_reply'])[:140]}\n【确认派单请再次确认 #{did}】",
                duration_s=20.0,
                store=store,
            )
            if s2_t3_payload is not None:
                deliver_pending_step2_pushes(store, client, env_file, only_decision_id=did)
            return {"status": "awaiting_second_confirm", "project": proj_name, "provider": provider, "model": model, "task_mode": t3_mode, "confirm_todo_id": cid}, armed

        day = datetime.now().strftime("%Y-%m-%d")
        t3_cap = _parse_daily_t3_cap(env_file)
        tx_status, updated_row, job = store.atomic_step2_approve_and_create_job(
            decision_id=did,
            expected_revision=rev,
            channel=channel,
            executor="t3_code",
            daily_cap_key=f"t3_dispatch_count:{day}",
            daily_cap=t3_cap,
            voice_event_key=voice_event_key,
            voice_cursor=voice_cursor,
            clear_voice_binding=is_voice,
            initial_state="queued" if enqueue_execution is not None else "starting",
        )
        if tx_status == "daily_capped":
            store.set_execution_result(did, "t3_daily_capped", f"今日 T3 派单已达上限 {t3_cap}")
            return {"status": "t3_daily_capped", "daily_t3_cap": t3_cap}, row
        if tx_status != "ok" or not updated_row or not job:
            return {"status": tx_status, "job_id": job.get("id") if job else None}, updated_row

        if enqueue_execution is not None:
            enqueue_execution(int(job["id"]))
            return {"status": "queued_async", "executor": "t3_code", "project": proj_name, "job_id": int(job["id"])}, updated_row

        return _run_t3_job(
            store,
            job=job,
            updated_row=updated_row,
            client=client,
            proj_name=proj_name,
            channel=channel,
            t3_dispatcher=t3_dispatcher,
            env_file=env_file,
        )

    return {"status": "unsupported_action"}, row


def deliver_pending_step2_pushes(
    store: HubStore,
    notifier: Any,
    env_file: Path = DEFAULT_ENV_FILE,
    *,
    only_decision_id: int | None = None,
) -> dict[str, Any]:
    """Round-3 + P1-10 fix: atomically claim persisted Step-2 push per (decision_id, revision) so concurrent delivery NEVER duplicates or deletes newer revisions."""
    sent: list[int] = []
    cancelled: list[int] = []
    deferred: list[int] = []
    for p in store.list_pending_step2_pushes():
        did = int(p["decision_id"])
        if only_decision_id is not None and did != only_decision_id:
            continue
        req_rev = int(p["decision_revision"])
        req_status = str(p["expected_status"])
        cur = store.get_decision(did)
        if not cur or str(cur["status"]) != req_status or int(cur.get("revision") or 1) != req_rev:
            store.clear_step2_push(did, decision_revision=req_rev)
            cancelled.append(did)
            continue
        if not (isinstance(notifier, HubNotifier) and notifier.has_remote_push):
            deferred.append(did)
            continue
        claim_tok = store.atomic_claim_step2_push(did, req_rev)
        if not claim_tok:
            deferred.append(did)
            continue
        # Re-verify current row right after claim before firing HTTP POST
        cur_after = store.get_decision(did)
        if not cur_after or str(cur_after["status"]) != req_status or int(cur_after.get("revision") or 1) != req_rev:
            store.clear_step2_push(did, decision_revision=req_rev, claim_token=claim_tok)
            cancelled.append(did)
            continue
        click_url, actions = _build_remote_actions_for_rows([cur_after], env_file)
        # P0-5 + Codex P0-2 + R2 P1-3 fix: for Grok/Grok-fallback, NEVER ship draft plaintext OR signed URLs over public ntfy!
        is_grok_item = _is_grok_sourced(cur_after)
        include_draft = (not is_grok_item) and (get_config("PUSH_INCLUDE_DRAFT", "", env_file) == "1")
        act_type = normalize_action_type(str(cur_after.get("action_type") or "review_only"))
        if is_grok_item:
            click_url = ""
            actions = []
            dyn_title = f"Grok 待二次确认 #{did}"
            dyn_body = f"#{did} 已进入二次确认，请在 Mac 看板或眼镜语音核对全文后确认"
        elif act_type == "wechat_reply":
            is_hr = requires_second_confirm(cur_after)
            dyn_title = f"{'⚠️高危二次确认' if is_hr else '请二次确认发'} #{did}"
            dyn_body = str(cur_after.get("draft_reply") or "")[:120] if include_draft else f"#{did} 已进入二次确认，点开核对全文后发出"
        elif act_type == "t3_task":
            proj_lbl = str(cur_after.get("project") or "T3")
            dyn_title = f"请二次确认派T3 #{did} ({proj_lbl})"
            dyn_body = str(cur_after.get("summary") or "")[:80] if include_draft else f"#{did} ({proj_lbl}) 已进入二次确认，点开核对后派单"
        else:
            dyn_title = str(p["title"])
            dyn_body = str(p["body"]) if include_draft else f"#{did} 等待确认，点开查看详情"
        res = _safe_notify(
            notifier,
            dyn_title,
            dyn_body,
            urgent=bool(p.get("urgent", 1)),
            click_url=click_url,
            actions=actions or None,
            remote_only=True,
        )
        if _notification_succeeded(res):
            store.clear_step2_push(did, decision_revision=req_rev, claim_token=claim_tok)
            sent.append(did)
        else:
            store.bump_step2_push_attempt(did, req_rev, claim_token=claim_tok)
            deferred.append(did)
    return {"sent": sent, "cancelled": cancelled, "deferred": deferred}


def reconcile_jobs(
    store: HubStore,
    notifier: Any,
    *,
    status_fetcher: Callable[..., dict[str, Any]] = fetch_t3_thread_status,
    openrayneo_client: OpenRayneoClient | None = None,
    starting_timeout_s: float = 90.0,
    push_claim_timeout_s: float = 60.0,
    env_file: Path = DEFAULT_ENV_FILE,
) -> dict[str, Any]:
    """Poll active T3 jobs with version-locked state updates, recover orphans/push-claims, retry Step-2 pushes, and callback once per key."""
    recovered_orphans: list[dict[str, Any]] = []
    for orphan in store.list_orphaned_starting_jobs(older_than_s=starting_timeout_s):
        recovered = store.recover_orphaned_starting_job(int(orphan["id"]))
        if recovered:
            recovered_orphans.append({"job_id": int(recovered["id"]), "decision_id": int(recovered["decision_id"]), "executor": recovered["executor"]})

    recovered_push_claims = store.recover_stranded_push_claims(older_than_s=push_claim_timeout_s)
    step2_pushes = deliver_pending_step2_pushes(store, notifier, env_file)

    # Bug #5 fix: expire stale awaiting_second_confirm & aged unacted L1 pending items automatically
    try:
        ttl2 = int(get_config("SECOND_CONFIRM_TTL_MINUTES", "30", env_file) or "30")
    except ValueError:
        ttl2 = 30
    try:
        ttl_l1 = int(get_config("PENDING_L1_TTL_DAYS", "7", env_file) or "7")
    except ValueError:
        ttl_l1 = 7
    expired_stale = store.expire_stale_decisions(second_confirm_ttl_minutes=ttl2, pending_l1_ttl_days=ttl_l1)
    if openrayneo_client is not None and expired_stale.get("todo_ids_to_clean"):
        for tid in expired_stale["todo_ids_to_clean"]:
            try:
                openrayneo_client.delete_todo(tid)
            except Exception as exc:
                log_event("warn", "reconcile", "cleanup_expired_todo_failed", exc=exc, meta={"todo_id": tid})

    jobs = store.list_active_t3_jobs()
    updated: list[dict[str, Any]] = []
    callbacks_sent: list[dict[str, Any]] = []
    derived_written: list[dict[str, Any]] = []

    # CC P0 fix: notify recent (<=1h) orphaned/outcome_unknown/dispatch-failed Poki & T3 jobs so NO failure goes silent!
    for rj in store.list_unnotified_recent_terminal_jobs(max_age_s=3600.0):
        r_row = store.get_decision(int(rj["decision_id"]))
        if _notify_job_terminal_outcome(store, notifier, openrayneo_client, rj, r_row, env_file=env_file):
            callbacks_sent.append(
                {
                    "job_id": int(rj["id"]),
                    "decision_id": int(rj["decision_id"]),
                    "state": str(rj["state"]),
                    "executor": str(rj.get("executor") or ""),
                }
            )

    for job in jobs:
        jid = int(job["id"])
        did = int(job["decision_id"])
        old_state = str(job["state"])
        old_version = int(job.get("version") or 1)
        att_seq = int(job.get("attention_seq") or 0)
        tid = str(job["external_ref"])
        row = store.get_decision(did) or {}
        project = str(row.get("project") or "T3")
        dec_summary = str(row.get("summary") or f"任务#{did}")

        polled_fresh_full = False
        if old_state in ("running", "waiting_input"):
            expected_run_id = store.get_kv(f"job_run_id:{jid}", "")
            st = _call_status_fetcher(status_fetcher, tid, expected_run_id=expected_run_id)
            if not st.get("ok"):
                continue
            latest_run_id = str(st.get("latest_run_id") or "")
            new_state = str(st.get("state") or old_state)
            # P0-4 fix: if a mock 1-arg fetcher ignored expected_run_id and returned a DIFFERENT latest_run_id, enforce exact run boundary!
            if expected_run_id and latest_run_id and latest_run_id != expected_run_id and not st.get("unverified_run"):
                m_exp = re.search(r":ordinal:(\d+)$", expected_run_id)
                m_lat = re.search(r":ordinal:(\d+)$", latest_run_id)
                if m_exp and m_lat and int(m_lat.group(1)) < int(m_exp.group(1)):
                    new_state = "running"
                elif str(st.get("raw_status") or "") != "superseded_run_completed":
                    # Different (newer) run returned without verified match -> NEVER claim done or copy newer run's reply!
                    st = {
                        **st,
                        "state": "outcome_unknown",
                        "summary": "结果待核对（该线程已有更新轮次，请点链接查看本轮记录）",
                        "full_text": "",
                        "unverified_run": True,
                    }
                    new_state = "outcome_unknown"
            if st.get("unverified_run"):
                new_state = "outcome_unknown"
            summary_txt = str(st.get("summary") or ("" if new_state in ("failed", "outcome_unknown") else (job.get("result_summary") or "")))
            full_txt = "" if new_state == "outcome_unknown" else str(st.get("full_text") or "")
            polled_fresh_full = bool(full_txt)
            link = str(st.get("link") or job.get("external_url") or "")
            err_txt = str(st.get("error") or "")
            if new_state == "waiting_input" and old_state != "waiting_input":
                att_seq += 1
            if new_state != old_state or (summary_txt and summary_txt != job.get("result_summary")):
                # P1-3 fix: persist readable_doc atomically INSIDE the SAME BEGIN IMMEDIATE TX as job state transition!
                doc_title = (
                    (f"✓ T3完成 #{did} ({project})" if new_state == "done" else f"T3 #{did} ({project})")
                    if (polled_fresh_full and new_state in ("done", "waiting_input", "failed"))
                    else None
                )
                doc_text = f"{dec_summary}\n\n{full_txt}" if doc_title else None
                won, fresh_job = store.conditional_update_job_state(
                    jid,
                    expected_version=old_version,
                    new_state=new_state,
                    external_url=link,
                    result_summary=summary_txt,
                    error_text=err_txt if new_state in ("failed", "outcome_unknown") else None,
                    attention_seq=att_seq,
                    decision_id=did,
                    tid=tid,
                    readable_doc_title=doc_title,
                    readable_doc_text=doc_text,
                )
                if not won:
                    # Another reconciler already advanced version or committed a terminal state -> DO NOT overwrite or emit stale callback!
                    continue
                job = fresh_job or job
                updated.append({"job_id": jid, "decision_id": did, "old": old_state, "new": new_state})
                if new_state in ("done", "failed", "outcome_unknown"):
                    store.release_sticky_ops_thread(project, jid)
            else:
                # Re-read latest version/state before considering callback retry so a superseded waiting_input never pushes after done
                latest = store.get_job(jid)
                if not latest or int(latest.get("version") or 1) != old_version:
                    continue
                job = latest
        else:
            new_state = old_state
            summary_txt = str(job.get("result_summary") or "")
            # P1-3 fix: on terminal callback retry, read ALREADY-SAVED full_text (never clobber cache with short summary!)
            cached_doc = store.get_readable_doc(did, status_fetcher=None)
            full_txt = str(cached_doc.get("text") or summary_txt) if cached_doc else summary_txt
            link = str(job.get("external_url") or "")
            err_txt = str(job.get("error_text") or "")

        cur_ver = int(job.get("version") or old_version)
        cur_att_seq = int(job.get("attention_seq") or att_seq)
        notify_key = f"waiting_input:{cur_att_seq}" if new_state == "waiting_input" else new_state
        if new_state in ("done", "waiting_input", "failed") and str(job.get("callback_sent_state") or "") != notify_key:
            # Blocker #9 + P1-2 fix: unique token claim bound to exact (state, version, attention_seq)
            claim_tok = store.atomic_claim_job_callback(
                jid,
                notify_key,
                expected_state=new_state,
                expected_version=cur_ver,
                expected_attention_seq=cur_att_seq,
            )
            if claim_tok:
                # P1-2 fix: re-verify live job state/version right before network I/O so superseded waiting_input is aborted!
                live_j = store.get_job(jid)
                if not live_j or str(live_j.get("state") or "") != new_state or int(live_j.get("version") or 0) != cur_ver:
                    store.release_job_callback_claim(jid, notify_key, claim_token=claim_tok)
                    continue

                is_grok_item = _is_grok_sourced(row)
                include_draft = (not is_grok_item) and (get_config("PUSH_INCLUDE_DRAFT", "", env_file) == "1")
                redacted_remote = isinstance(notifier, HubNotifier) and not include_draft
                if new_state == "done":
                    title = f"✓ T3完成 #{did} ({project})"
                    body = (
                        f"#{did} ({project}) T3任务已完成，点开查看结果"
                        if redacted_remote
                        else f"{dec_summary[:26]}\n{summary_txt[:140] or '线程已完成，请查看结果'}"
                    )
                    if len(full_txt) > 90:
                        hud_body = f"{summary_txt[:85]}\n(长文可说「看全文」滚屏)"
                    else:
                        hud_body = f"{dec_summary[:24]}\n{summary_txt[:90] or '线程已完成'}"
                    urgent = True
                    tags = ["white_check_mark"]
                elif new_state == "waiting_input":
                    title = f"⚠️ T3等你拍板 #{did} ({project})"
                    body = (
                        f"#{did} ({project}) T3等待你拍板，点开处理"
                        if redacted_remote
                        else f"{dec_summary[:26]}\n线程正在等待你回答或审批高危变更"
                    )
                    hud_body = f"{dec_summary[:26]}\n线程正在等待你回答或审批高危变更"
                    urgent = True
                    tags = ["warning"]
                else:
                    title = f"✗ T3异常 #{did} ({project})"
                    body = (
                        f"#{did} ({project}) T3执行异常，点开核对"
                        if redacted_remote
                        else f"{dec_summary[:26]}\n{(err_txt or summary_txt or '执行中断/失败')[:130]}"
                    )
                    hud_body = f"{dec_summary[:24]}\n{(err_txt or summary_txt or '执行失败')[:85]}"
                    urgent = True
                    tags = ["x"]

                if not store.get_readable_doc(did, status_fetcher=None) and (full_txt or summary_txt):
                    store.save_readable_doc(
                        title,
                        f"{dec_summary}\n\n{full_txt or summary_txt}",
                        decision_id=did,
                        thread_id=tid,
                        job_id=jid,
                        job_version=cur_ver,
                    )
                push_res = _safe_notify(notifier, title, body, urgent=urgent, click_url="" if is_grok_item else link, tags=tags)
                hud_res: dict[str, Any] = {}
                if openrayneo_client is not None and _glasses_is_online(openrayneo_client)[0]:
                    try:
                        hud_res = openrayneo_client.show_hud_overlay(title, hud_body, duration_s=18.0)
                        _record_hud_auto_stop(store, hud_res, 18.0)
                    except Exception as exc:
                        hud_res = {"sent": False, "error": str(exc)}
                elif hasattr(notifier, "show_hud_overlay"):
                    try:
                        hud_res = notifier.show_hud_overlay(title, hud_body, duration_s=18.0)
                        _record_hud_auto_stop(store, hud_res, 18.0)
                    except Exception as exc:
                        hud_res = {"sent": False, "error": str(exc)}
                if _notification_succeeded(push_res) or bool(hud_res.get("sent")):
                    if store.mark_job_callback_sent(
                        jid, notify_key, claim_token=claim_tok, expected_state=new_state, expected_version=cur_ver
                    ):
                        callbacks_sent.append(
                            {
                                "job_id": jid,
                                "decision_id": did,
                                "state": notify_key,
                                "sent_channels": push_res.get("sent_channels") if isinstance(push_res, dict) else [],
                                "hud_channel": hud_res.get("channel") if isinstance(hud_res, dict) else "",
                            }
                        )
                    else:
                        store.release_job_callback_claim(jid, notify_key, claim_token=claim_tok)
                else:
                    store.release_job_callback_claim(jid, notify_key, claim_token=claim_tok)

        if new_state == "done" and str(job.get("derived_state") or "") == "pending" and openrayneo_client is not None:
            try:
                ref = json.loads(str(row.get("source_ref") or "{}"))
                rec_id = str(ref.get("record_id") or "")
                src_rev = int(ref.get("source_revision") or 0)
                if not rec_id or src_rev <= 0:
                    store.update_job(jid, derived_state="not_applicable")
                elif openrayneo_client.local_service_ready():
                    # P1-8 fix: Bridge strictly requires UUID for derived id (use deterministic UUIDv5 + fixed revision=1 for idempotent retry)!
                    derived_uuid = str(uuid.uuid5(uuid.NAMESPACE_URL, f"rayneo-hub:derived:{rec_id}:job:{jid}"))
                    wb = openrayneo_client.post_record_derived(
                        record_id=rec_id,
                        source_revision=src_rev,
                        kind="analysis",
                        text=f"[RayNeo Hub -> T3 完成 #{did} | {project}]\n{dec_summary}\n结果：{summary_txt or '已完成'}",
                        tags=["rayneo-hub", "t3-done", project],
                        derived_id=derived_uuid,
                        revision=1,
                    )
                    store.update_job(jid, derived_state="written")
                    derived_written.append({"job_id": jid, "record_id": rec_id, "derived_id": derived_uuid, "queued": wb.get("queued")})
            except OpenRayneoError as exc:
                if exc.status in (400, 404, 409):
                    store.update_job(jid, derived_state="failed_permanent", error_text=f"derived_http_{exc.status}:{str(exc)[:180]}")
            except Exception as exc:
                log_event("warn", "reconcile", "derived_writeback_error", exc=exc, meta={"job_id": jid, "decision_id": did})

    return {
        "checked": len(jobs),
        "recovered_orphans": recovered_orphans,
        "recovered_push_claims": recovered_push_claims,
        "expired_stale": expired_stale,
        "step2_pushes": step2_pushes,
        "updated": updated,
        "callbacks_sent": callbacks_sent,
        "derived_written": derived_written,
    }


def ingest_lifelog_text(
    store: HubStore,
    raw_text: str,
    *,
    title: str = "全天智记",
    source: str = "lifelog_share",
    source_ref: dict[str, Any] | None = None,
    env_file: Path = DEFAULT_ENV_FILE,
    notifier: Any = None,
) -> dict[str, Any]:
    llm_base, llm_model, llm_key = _resolve_llm_config(env_file)
    items, llm_note = ingest_lifelog_to_items(
        raw_text,
        title=title,
        source=source,
        source_ref=source_ref,
        api_base=llm_base,
        model=llm_model,
        api_key=llm_key,
    )
    if source_ref and source_ref.get("record_id") and int(source_ref.get("source_revision") or 0) > 0:
        sync_res = store.sync_record_revision(
            str(source_ref["record_id"]),
            int(source_ref["source_revision"]),
            items,
        )
        inserted = sync_res["inserted"]
        invalidated = sync_res["invalidated"]
        if notifier is not None:
            for tid in sync_res.get("todos_to_delete") or []:
                try:
                    notifier.delete_todo(tid)
                except Exception:
                    pass
    else:
        inserted = store.upsert_items(items)
        invalidated = []
    notified = False
    if inserted and notifier is not None:
        click_url, actions = _build_remote_actions_for_rows(inserted[:4], env_file)
        include_draft = get_config("PUSH_INCLUDE_DRAFT", "", env_file) == "1"
        if isinstance(notifier, HubNotifier) and not include_draft:
            body = "\n".join(f"#{r['id']}[{r['project']}] 待核对（点开看详情）" for r in inserted[:3])
        else:
            body = "\n".join(f"#{r['id']}[{r['project']}] {r['summary'][:20]}" for r in inserted[:3])
        res = _safe_notify(
            notifier,
            f"智记已分诊({len(inserted)}条)",
            body,
            urgent=any(r.get("tier") == "L2" for r in inserted),
            click_url=click_url,
            actions=actions or None,
        )
        notified = _notification_succeeded(res)
    return {
        "llm_note": llm_note,
        "extracted": len(items),
        "newly_queued": len(inserted),
        "invalidated_stale": invalidated,
        "notified": notified,
        "items": [
            {"id": r["id"], "revision": r["revision"], "tier": r["tier"], "project": r["project"], "action_type": r["action_type"], "summary": r["summary"]}
            for r in inserted
        ],
    }


def sync_openrayneo_records(
    store: HubStore,
    client: OpenRayneoClient,
    *,
    env_file: Path = DEFAULT_ENV_FILE,
    notifier: Any = None,
) -> dict[str, Any]:
    if not client.local_service_ready():
        return {"ok": False, "skipped": "openrayneo_local_service_unreachable"}
    # P1-9 fix: DO NOT filter by endedAt > last_ms (real Bridge excludes endedAt <= from and would miss same-endedAt newer revisions!).
    # Query metadata and deduplicate strictly by monotonic `openrayneo_rec_rev:<record_id>`.
    resp = client.query_records()
    records = resp.get("records") if isinstance(resp, dict) else (resp if isinstance(resp, list) else [])
    processed = 0
    total_queued = 0
    for rec in records or []:
        if not isinstance(rec, dict):
            continue
        rec_id = str(rec.get("id") or "").strip()
        src_rev = int(rec.get("revision") or 0)
        if not rec_id or src_rev <= 0:
            continue
        seen_key = f"openrayneo_rec_rev:{rec_id}"
        if int(store.get_kv(seen_key, "0") or "0") >= src_rev:
            continue
        parts: list[str] = []
        if str(rec.get("summary") or "").strip():
            parts.append(str(rec["summary"]).strip())
        for seg in (rec.get("segments") or [])[-30:]:
            if isinstance(seg, dict) and str(seg.get("text") or "").strip():
                speaker = str(seg.get("speaker") or "")
                parts.append(f"{speaker}: {seg['text'].strip()}" if speaker else seg["text"].strip())
        raw_text = "\n".join(parts).strip()
        if not raw_text:
            # P1-9 fix: empty body on a newer revision means notes were cleared -> supersede existing unexecuted candidates!
            sync_res = store.sync_record_revision(rec_id, src_rev, [])
            if notifier is not None:
                for tid in sync_res.get("todos_to_delete") or []:
                    try:
                        notifier.delete_todo(tid)
                    except Exception:
                        pass
            processed += 1
            continue
        title = str(rec.get("title") or "OpenRayneo会议记录").strip()[:40]
        res = ingest_lifelog_text(
            store,
            raw_text,
            title=title,
            source="lifelog_openrayneo",
            source_ref={"record_id": rec_id, "source_revision": src_rev},
            env_file=env_file,
            notifier=notifier,
        )
        processed += 1
        total_queued += int(res.get("newly_queued") or 0)
    return {"ok": True, "records_scanned": len(records or []), "records_processed": processed, "newly_queued": total_queued}


def _resolve_llm_config(env_file: Path = DEFAULT_ENV_FILE) -> tuple[str, str, str]:
    cloud_base = get_config("LLM_API_BASE", "", env_file)
    cloud_key = get_config("LLM_API_KEY", "", env_file) or get_config("DASHSCOPE_API_KEY", "", env_file)
    cloud_model = get_config("LLM_MODEL", "", env_file)
    if cloud_base and cloud_key:
        return cloud_base, cloud_model or "qwen-flash", cloud_key
    lan_base = get_config("LAN_LLM_API_BASE", "", env_file)
    lan_model = get_config("LAN_LLM_MODEL", "qwen3:14b", env_file)
    return lan_base, lan_model, "ollama"


def _pid_alive(name: str) -> bool:
    pid_file = Path.home() / ".local" / "share" / "rayneo-hub" / "run" / f"{name}.pid"
    if not pid_file.exists():
        return False
    try:
        pid = int(pid_file.read_text(encoding="utf-8").strip())
        os.kill(pid, 0)
        return True
    except (OSError, ValueError):
        return False


def build_board_snapshot(store: HubStore, env_file: Path = DEFAULT_ENV_FILE) -> dict[str, Any]:
    queue = _active_queue(store)
    focused = _get_focused_row(store)
    llm_base, llm_model, llm_key = _resolve_llm_config(env_file)
    glasses_online = False
    try:
        client = OpenRayneoClient(env_file=env_file, timeout=1.5)
        glasses_online, _ = _glasses_is_online(client)
    except Exception:
        glasses_online = False
    is_cloud = bool(llm_base and llm_key != "ollama" and "192.168." not in llm_base and "127.0.0.1" not in llm_base)
    ntfy_url = get_config("NTFY_URL", "", env_file)
    bark_url = get_config("BARK_URL", "", env_file)
    webhook_url = get_config("NOTIFY_WEBHOOK_URL", "", env_file)
    push_channels: list[str] = []
    if ntfy_url:
        push_channels.append("ntfy")
    if bark_url:
        push_channels.append("bark")
    if webhook_url:
        push_channels.append("webhook")
    if glasses_online:
        push_channels.append("openrayneo")
    recent_jobs = store.list_recent_jobs(limit=6)
    return {
        "glasses_online": glasses_online,
        "ntfy_configured": bool(ntfy_url),
        "bark_configured": bool(bark_url),
        "webhook_configured": bool(webhook_url),
        "push_channels": push_channels,
        "poki_running": _pid_alive("poki"),
        "watcher_running": _pid_alive("watcher"),
        "hub_server_running": _pid_alive("hub-server"),
        "daily_push_count": store.daily_push_count(),
        "daily_cap": DEFAULT_DAILY_GLASSES_CAP,
        "daily_t3_count": store.daily_t3_count(),
        "daily_t3_cap": _parse_daily_t3_cap(env_file),
        "poki_breaker_open": store.is_poki_breaker_open(),
        "llm_mode": "cloud" if is_cloud else ("lan_4090" if llm_base else "rules_only"),
        "llm_model": llm_model if llm_base else "",
        "focused_id": int(focused["id"]) if focused else None,
        "queue": [
            {
                "id": int(r["id"]),
                "revision": int(r.get("revision") or 1),
                "source": str(r.get("source") or ""),
                "tier": str(r.get("tier") or "L1"),
                "status": str(r["status"]),
                "action_type": normalize_action_type(str(r["action_type"])),
                "project": str(r["project"]),
                "target_chat": str(r["target_chat"]),
                "summary": str(r["summary"]),
                "draft_reply": str(r["draft_reply"]),
                "risk": str(r["risk"]),
                "execution_status": str(r.get("execution_status") or ""),
                "execution_note": str(r.get("execution_note") or ""),
            }
            for r in queue
        ],
        "recent_jobs": [
            {
                "id": int(j["id"]),
                "decision_id": int(j["decision_id"]),
                "executor": str(j["executor"]),
                "state": str(j["state"]),
                "project": str(j.get("project") or ""),
                "summary": str(j.get("decision_summary") or ""),
                "result_summary": str(j.get("result_summary") or ""),
                "external_url": str(j.get("external_url") or ""),
                "updated_at": str(j.get("updated_at") or ""),
            }
            for j in recent_jobs
        ],
    }


def action_focus(store: HubStore, decision_id: int, client: Any = None) -> dict[str, Any]:
    row = store.get_decision(decision_id)
    if not row or row["status"] not in ("pending", "awaiting_second_confirm"):
        return {"action": "focus", "status": "not_actionable", "id": decision_id}
    store.set_kv("focused_decision_id", str(decision_id))
    if client is not None:
        stage = "【待二次确认】" if row["status"] == "awaiting_second_confirm" else f"[{row.get('tier', 'L1')}]"
        _notify_hud(
            client,
            f"{stage} #{row['id']}→{str(row['target_chat'])[:12]}",
            f"摘要：{row['summary']}\n拟发：{row['draft_reply'][:140]}",
            duration_s=15.0,
            store=store,
        )
    return {"action": "focus", "focused_id": decision_id, "revision": int(row.get("revision") or 1)}


def action_read_full(
    store: HubStore,
    client: Any,
    decision_id: int | None = None,
    *,
    status_fetcher: Callable[..., dict[str, Any]] | None = fetch_t3_thread_status,
) -> dict[str, Any]:
    """Open the latest T3 result (or target decision) in RayNeo iO Teleprompter manual crown-scroll mode (scroll=3)."""
    doc = store.get_readable_doc(decision_id, status_fetcher=status_fetcher)
    if not doc:
        return {"action": "read-full", "ok": False, "error": "no_readable_doc"}
    if client is None or not hasattr(client, "open_teleprompter_reader"):
        return {"action": "read-full", "ok": False, "error": "teleprompter_unsupported", "doc": doc}
    try:
        res = client.open_teleprompter_reader(
            str(doc.get("title") or "RayNeo Hub 全文"),
            str(doc.get("text") or ""),
            scroll_mode=3,
            countdown=0,
        )
        return {
            "action": "read-full",
            "ok": bool(res.get("sent")),
            "decision_id": doc.get("decision_id"),
            "title": doc.get("title"),
            "chars": len(str(doc.get("text") or "")),
            "result": res,
        }
    except Exception as exc:
        return {"action": "read-full", "ok": False, "error": f"{type(exc).__name__}: {exc}"}


def action_update_draft(
    store: HubStore,
    decision_id: int,
    new_text: str,
    *,
    expected_revision: int | None = None,
) -> dict[str, Any]:
    cleaned = new_text.strip()
    if not cleaned:
        return {"action": "update-draft", "ok": False, "error": "empty_draft"}
    now = datetime.now().isoformat(timespec="seconds")
    with store._tx():
        row = store.get_decision(decision_id)
        if not row or row["status"] not in ("pending", "awaiting_second_confirm"):
            return {"action": "update-draft", "ok": False, "error": "not_editable"}
        if _is_grok_sourced(row) and len(cleaned) > GROK_DRAFT_MAX_CHARS:
            return {"action": "update-draft", "ok": False, "error": "draft_reply_too_long", "max_chars": GROK_DRAFT_MAX_CHARS}
        cur_rev = int(row.get("revision") or 1)
        if expected_revision is not None and cur_rev != int(expected_revision):
            return {"action": "update-draft", "ok": False, "error": "stale_revision", "current_revision": cur_rev}
        cur = store.conn.execute(
            """
            UPDATE decisions
            SET draft_reply = ?, was_revised = 1, revision = revision + 1,
                status = 'pending', glasses_confirm_todo_id = NULL, updated_at = ?
            WHERE id = ? AND status IN ('pending', 'awaiting_second_confirm') AND revision = ?
            """,
            (cleaned[:300], now, decision_id, cur_rev),
        )
        if cur.rowcount != 1:
            return {"action": "update-draft", "ok": False, "error": "concurrent_update"}
        store.conn.execute("DELETE FROM pending_step2_pushes WHERE decision_id = ?", (decision_id,))
        updated = store.get_decision(decision_id) or row
    return {
        "action": "update-draft",
        "ok": True,
        "id": decision_id,
        "revision": int(updated["revision"]),
        "status": str(updated["status"]),
        "draft_reply": str(updated["draft_reply"]),
        "row": updated,
    }


def action_update_project(
    store: HubStore,
    decision_id: int,
    project: str,
    *,
    expected_revision: int | None = None,
    expected_status: str | None = None,
) -> dict[str, Any]:
    proj = project.strip().lower()
    if proj not in get_known_projects():
        return {"action": "set-project", "ok": False, "error": f"unknown_project:{proj}"}
    now = datetime.now().isoformat(timespec="seconds")
    with store._tx():
        row = store.get_decision(decision_id)
        if not row or row["status"] not in ("pending", "awaiting_second_confirm"):
            return {"action": "set-project", "ok": False, "error": "not_editable"}
        cur_rev = int(row.get("revision") or 1)
        if expected_revision is not None and cur_rev != int(expected_revision):
            return {"action": "set-project", "ok": False, "error": "stale_revision", "current_revision": cur_rev}
        if expected_status is not None and str(row["status"]) != expected_status:
            return {"action": "set-project", "ok": False, "error": "stale_state", "current_status": row["status"]}
        cur = store.conn.execute(
            """
            UPDATE decisions
            SET project = ?, revision = revision + 1,
                status = 'pending', glasses_confirm_todo_id = NULL, updated_at = ?
            WHERE id = ? AND status IN ('pending', 'awaiting_second_confirm') AND revision = ?
            """,
            (proj, now, decision_id, cur_rev),
        )
        if cur.rowcount != 1:
            return {"action": "set-project", "ok": False, "error": "concurrent_update"}
        store.conn.execute("DELETE FROM pending_step2_pushes WHERE decision_id = ?", (decision_id,))
        updated = store.get_decision(decision_id) or row
    return {"action": "set-project", "ok": True, "id": decision_id, "project": proj, "revision": int(updated["revision"]), "row": updated}




def action_next(store: HubStore, client: Any = None) -> dict[str, Any]:
    queue = _active_queue(store)
    if not queue:
        store.set_kv("focused_decision_id", "")
        return {"action": "next", "focused": None, "remaining": 0}

    fid = store.get_kv("focused_decision_id", "")
    idx = 0
    if fid.isdigit():
        ids = [int(r["id"]) for r in queue]
        if int(fid) in ids:
            idx = (ids.index(int(fid)) + 1) % len(queue)
    row = queue[idx]
    store.set_kv("focused_decision_id", str(row["id"]))

    if client is not None:
        stage = "【待二次确认】" if row["status"] == "awaiting_second_confirm" else f"[{row.get('tier', 'L1')}]"
        title = f"{stage} #{row['id']}→{str(row['target_chat'])[:12]}"
        body = f"摘要：{row['summary']}\n拟发：{row['draft_reply'][:140]}"
        _notify_hud(client, title, body, duration_s=15.0, store=store)
    return {
        "action": "next",
        "focused": {
            "id": row["id"],
            "revision": int(row.get("revision") or 1),
            "status": row["status"],
            "tier": row.get("tier"),
            "target_chat": row["target_chat"],
            "summary": row["summary"],
            "draft_reply": row["draft_reply"],
        },
        "row": row,
        "index": idx + 1,
        "remaining": len(queue),
    }


def action_confirm(
    store: HubStore,
    client: Any,
    outbox_path: Path = DEFAULT_OUTBOX,
    *,
    decision_id: int | None = None,
    expected_revision: int | None = None,
    expected_status: str | None = None,
    poki_device: str | None = None,
    enable_t3: bool = False,
    channel: str = "mac_hotkey",
    poki_sender: Callable[..., dict[str, Any]] = send_wechat_guarded,
    poki_caller_factory: Callable[[], Any] = PokiCLICaller,
    t3_dispatcher: Callable[..., dict[str, Any]] = dispatch_t3_task,
    env_file: Path = DEFAULT_ENV_FILE,
    voice_event_key: tuple[str, int] | None = None,
    voice_cursor: int | None = None,
    revised_draft: str | None = None,
    enqueue_execution: Callable[[int], None] | None = None,
) -> dict[str, Any]:
    if decision_id is not None and decision_id > 0:
        row = store.get_decision(decision_id)
        if not row:
            return {"action": "confirm", "status": "not_found", "decision_id": decision_id}
        if row["status"] not in ("pending", "awaiting_second_confirm"):
            return {"action": "confirm", "status": "not_actionable", "decision_id": decision_id, "current_status": row["status"]}
    else:
        row = _get_focused_row(store)
        if not row:
            return {"action": "confirm", "status": "empty"}

    did = int(row["id"])
    cur_rev = int(row.get("revision") or 1)
    cur_status = str(row["status"])

    if expected_revision is not None and cur_rev != int(expected_revision):
        return {
            "action": "confirm",
            "status": "stale_revision",
            "decision_id": did,
            "expected_revision": expected_revision,
            "current_revision": cur_rev,
        }
    if expected_status is not None and cur_status != expected_status:
        return {
            "action": "confirm",
            "status": "stale_state",
            "decision_id": did,
            "expected_status": expected_status,
            "current_status": cur_status,
        }

    was_awaiting2 = cur_status == "awaiting_second_confirm" and revised_draft is None
    # Never let mobile HTTP confirm hijack desktop/voice focus!
    if not channel.startswith("mobile"):
        store.set_kv("focused_decision_id", str(did))
    eff_channel = f"{channel}_confirm2" if was_awaiting2 else channel

    dispatch, tx_row = _execute_confirm_step(
        store,
        row,
        client,
        is_second_confirm=was_awaiting2,
        channel=eff_channel,
        poki_device=poki_device,
        enable_t3=enable_t3,
        poki_sender=poki_sender,
        poki_caller_factory=poki_caller_factory,
        t3_dispatcher=t3_dispatcher,
        env_file=env_file,
        voice_event_key=voice_event_key,
        voice_cursor=voice_cursor,
        revised_draft=revised_draft,
        enqueue_execution=enqueue_execution,
    )
    if dispatch.get("status") in ("stale_revision", "stale_state", "conflict_retry", "duplicate_event", "empty_draft", "draft_reply_too_long"):
        return {"action": "confirm", "status": dispatch["status"], "decision_id": did}

    final_row = tx_row or row
    rec = record_approved_action(final_row, outbox_path)
    rec["dispatch"] = dispatch
    if dispatch.get("status") != "queued_async" and (
        was_awaiting2 or dispatch.get("status") not in ("awaiting_second_confirm", "needs_project", "t3_disabled", "t3_daily_capped")
    ):
        _cleanup_decision_todos(client, final_row)
    return {
        "action": "confirm",
        "decision_id": did,
        "revision": int(final_row.get("revision") or cur_rev),
        "step": 2 if was_awaiting2 else 1,
        "row": final_row,
        "record": rec,
    }


def action_cancel(
    store: HubStore,
    client: Any = None,
    *,
    decision_id: int | None = None,
    expected_revision: int | None = None,
    expected_status: str | None = None,
    channel: str = "mac_hotkey",
    voice_event_key: tuple[str, int] | None = None,
    voice_cursor: int | None = None,
) -> dict[str, Any]:
    if decision_id is not None and decision_id > 0:
        row = store.get_decision(decision_id)
        if not row or row["status"] not in ("pending", "awaiting_second_confirm"):
            return {"action": "cancel", "status": "not_actionable", "decision_id": decision_id}
    else:
        row = _get_focused_row(store)
        if not row:
            return {"action": "cancel", "status": "empty"}

    did = int(row["id"])
    cur_rev = int(row.get("revision") or 1)
    if expected_revision is not None and cur_rev != int(expected_revision):
        return {"action": "cancel", "status": "stale_revision", "decision_id": did}
    if expected_status is not None and str(row["status"]) != expected_status:
        return {"action": "cancel", "status": "stale_state", "decision_id": did}

    expected_statuses = (expected_status,) if expected_status else ("pending", "awaiting_second_confirm")
    updated = _safe_transition(
        store,
        did,
        expected_statuses=expected_statuses,
        new_status="dismissed",
        channel=channel,
        expected_revision=cur_rev,
        voice_event_key=voice_event_key,
        voice_cursor=voice_cursor,
        voice_binding_mode="clear" if channel.startswith("glasses_voice") else "none",
    )
    if not updated:
        return {"action": "cancel", "status": "conflict_retry", "decision_id": did}
    if client is not None:
        for col in ("glasses_todo_id", "glasses_confirm_todo_id"):
            val = str(row.get(col) or "")
            if val and not val.startswith(("push-", "claiming-")):
                try:
                    client.delete_todo(val)
                except Exception:
                    pass
    nxt = _active_queue(store)
    if not channel.startswith("mobile"):
        store.set_kv("focused_decision_id", str(nxt[0]["id"]) if nxt else "")
    return {"action": "cancel", "decision_id": did, "remaining": len(nxt), "row": updated}


def _is_todo_completed(t: dict[str, Any]) -> bool:
    status_val = t.get("status")
    sync_state = str(t.get("syncState") or "")
    return (
        (status_val == 1 and sync_state in {"confirmed_by_glasses", "local_intent_with_glasses_status", ""})
        or bool(t.get("completed"))
        or bool(t.get("confirmed_by_glasses"))
    )


def _is_interactive_voice_event(ev: dict[str, Any], *, env_file: Path = DEFAULT_ENV_FILE) -> bool:
    """Blocker #4 + P0-3 fix: require verifiable interactive wake origin AND strict self identity (never trust unverified voiceprint/manual!)."""
    if ev.get("backfill") is True:
        return False
    source = str(ev.get("source") or "").strip().lower()
    if source in NON_INTERACTIVE_EVENT_SOURCES:
        return False
    if source and source not in INTERACTIVE_EVENT_SOURCES:
        return False
    identity = str(ev.get("identityBasis") or "").strip().lower()
    if identity in SELF_IDENTITIES:
        pass
    elif identity in {"voiceprint", "manual"}:
        self_pid = get_config("OPENRAYNEO_SELF_PERSON_ID", "", env_file).strip()
        ev_pid = str(ev.get("personId") or "").strip()
        if not (self_pid and ev_pid and ev_pid == self_pid):
            return False
    else:
        return False
    target = ev.get("replyTarget") if isinstance(ev.get("replyTarget"), dict) else {}
    t_path = str(target.get("path") or "")
    has_native_target = t_path == "/v1/assistant/native/reply" and bool(str(target.get("wakeID") or "").strip())
    has_prompt_target = t_path == "/v1/prompts/text" and bool(str(target.get("sid") or "").strip())
    if source == "native" and not has_native_target:
        return False
    if source == "realtime" and not has_prompt_target:
        return False
    has_live_target = has_native_target or has_prompt_target
    if not has_live_target and source not in INTERACTIVE_EVENT_SOURCES:
        return False
    return True


def _run_voice_read_full(
    store: HubStore,
    client: Any,
    ev: dict[str, Any],
    decision_id: int | None,
) -> dict[str, Any]:
    """Execute stop_native_capture -> action_read_full with transient busy-409 retry (preserving user cancel!)."""
    if hasattr(client, "stop_native_capture"):
        try:
            stop_res = client.stop_native_capture(ev)
            if isinstance(stop_res, dict) and stop_res.get("stopped") is False:
                time.sleep(0.15)
        except Exception:
            time.sleep(0.15)
    read_res = action_read_full(store, client, decision_id=decision_id)
    raw_err = str(read_res.get("error") or "")
    # P1-5 fix: retry ONLY on transient session busy 409, NEVER when the glasses user explicitly cancelled script transfer!
    if not read_res.get("ok") and "409" in raw_err and "cancel" not in raw_err.lower():
        time.sleep(0.35)
        read_res = action_read_full(store, client, decision_id=decision_id)
        raw_err = str(read_res.get("error") or "")
    if not read_res.get("ok"):
        if raw_err == "no_readable_doc":
            err_msg = "当前没有可展开的长文内容。"
        elif "cancel" in raw_err.lower():
            err_msg = "已在镜端取消长文传输。"
        elif "409" in raw_err:
            err_msg = "当前有语音或字幕会话占用，请先短按退回桌面后再试。"
        else:
            err_msg = f"打开滚屏失败：{raw_err[:60]}"
        _safe_reply_agent(client, ev, err_msg, "长文阅读")
    return read_res


def poll_once(
    store: HubStore,
    client: Any,
    outbox_path: Path = DEFAULT_OUTBOX,
    poki_device: str | None = None,
    enable_t3: bool = False,
    *,
    preview_delay: float = DEFAULT_PREVIEW_DELAY_S,
    check_todos: bool = True,
    poki_sender: Callable[..., dict[str, Any]] = send_wechat_guarded,
    poki_caller_factory: Callable[[], Any] = PokiCLICaller,
    t3_dispatcher: Callable[..., dict[str, Any]] = dispatch_t3_task,
    target_resolver: Callable[[str], dict[str, Any]] | None = None,
    intent_resolver: Callable[[str], dict[str, Any] | None] | None = None,
    enqueue_read_full: Callable[[dict[str, Any], int | None], None] | None = None,
    enqueue_execution: Callable[[int], None] | None = None,
    env_file: Path = DEFAULT_ENV_FILE,
) -> dict[str, Any]:
    del preview_delay
    approved: list[dict[str, Any]] = []
    dismissed: list[int] = []
    voice_handled: list[dict[str, Any]] = []

    # 1. Silent crown Todo completions (throttled in fast 0.5s watch ticks so voice events never wait on /v1/todos/local)
    if check_todos:
        pending = store.list_pending(limit=20, tiers=("L2", "L1"))
        awaiting2 = store.list_awaiting_second_confirm(limit=20)
        by_todo_id = {
            str(r["glasses_todo_id"]): r
            for r in pending
            if r.get("glasses_todo_id") and not str(r["glasses_todo_id"]).startswith(("push-", "claiming-"))
        }
        by_confirm_id = {str(r["glasses_confirm_todo_id"]): r for r in awaiting2 if r.get("glasses_confirm_todo_id")}
    else:
        by_todo_id = {}
        by_confirm_id = {}

    if by_todo_id or by_confirm_id:
        # P1-7 fix: isolate /v1/todos/local errors so transient todo failures NEVER skip voice polling on this tick!
        try:
            local_todos = client.list_local_todos()
            todo_items = local_todos.get("items") or local_todos.get("todos") or []
        except Exception as exc:
            print(json.dumps({"todo_poll_error": f"{type(exc).__name__}: {exc}"}, ensure_ascii=False), file=sys.stderr, flush=True)
            todo_items = []
        for t in todo_items:
            if not _is_todo_completed(t):
                continue
            tid = str(t.get("eventID") or t.get("id") or "")
            if tid in by_confirm_id and _todo_title_matches_decision(t, int(by_confirm_id[tid]["id"])):
                target_row = by_confirm_id[tid]
                dispatch, tx_row = _execute_confirm_step(
                    store, target_row, client,
                    is_second_confirm=True, channel="glasses_todo_second_confirm",
                    poki_device=poki_device, enable_t3=enable_t3,
                    poki_sender=poki_sender, poki_caller_factory=poki_caller_factory,
                    t3_dispatcher=t3_dispatcher, env_file=env_file,
                    enqueue_execution=enqueue_execution,
                )
                if dispatch.get("status") not in ("stale_revision", "stale_state", "conflict_retry"):
                    final_r = tx_row or target_row
                    rec = record_approved_action(final_r, outbox_path)
                    rec["dispatch"] = dispatch
                    approved.append(rec)
                    if dispatch.get("status") != "queued_async":
                        _cleanup_decision_todos(client, final_r)
            elif tid in by_todo_id and _todo_title_matches_decision(t, int(by_todo_id[tid]["id"])):
                target_row = by_todo_id[tid]
                dispatch, tx_row = _execute_confirm_step(
                    store, target_row, client,
                    is_second_confirm=False, channel="glasses_todo_crown",
                    poki_device=poki_device, enable_t3=enable_t3,
                    poki_sender=poki_sender, poki_caller_factory=poki_caller_factory,
                    t3_dispatcher=t3_dispatcher, env_file=env_file,
                )
                if dispatch.get("status") not in ("stale_revision", "stale_state", "conflict_retry"):
                    rec = record_approved_action(tx_row or target_row, outbox_path)
                    rec["dispatch"] = dispatch
                    approved.append(rec)

    # 2. Native interactive voice commands (/v1/agent/events)
    last_epoch = store.get_kv("agent_epoch", "")
    last_cursor = int(store.get_kv("agent_cursor", "0") or "0")
    ev_resp = client.poll_agent_events(after=last_cursor)
    epoch = str(ev_resp.get("epoch", "") or "default")
    if last_epoch and epoch != last_epoch:
        # Round-3 + P1-11 fix: CAS-guarded epoch transition + verify re-polled response epoch matches!
        switched = store.switch_agent_epoch(epoch, expected_old_epoch=last_epoch)
        if not switched:
            return {"approved": approved, "dismissed": dismissed, "voice_handled": voice_handled, "cursor": int(store.get_kv("agent_cursor", "0") or "0")}
        ev_resp = client.poll_agent_events(after=0)
        repoll_epoch = str(ev_resp.get("epoch", "") or "default")
        if repoll_epoch != epoch:
            return {"approved": approved, "dismissed": dismissed, "voice_handled": voice_handled, "cursor": int(store.get_kv("agent_cursor", "0") or "0")}
        last_cursor = 0
    elif not last_epoch:
        store.switch_agent_epoch(epoch, expected_old_epoch="")
    new_cursor = last_cursor

    for ev in ev_resp.get("events") or []:
        seq = int(ev.get("sequence", 0))
        if seq > new_cursor:
            new_cursor = seq
        if store.is_voice_event_seen(epoch, seq):
            voice_handled.append({"sequence": seq, "intent": "duplicate_event_skipped"})
            continue

        ev_key = (epoch, seq)
        if not _is_interactive_voice_event(ev, env_file=env_file):
            store.claim_voice_event(epoch, seq, cursor=new_cursor)
            voice_handled.append({"sequence": seq, "intent": "ignored_non_interactive"})
            continue

        raw_voice_text = str(ev.get("text", ""))
        cmd = parse_voice_command(raw_voice_text)
        # CC P1 fix: silently absorb <=2-char unrecognized ASR fragments (e.g. '跟。', '嗯') without calling LLM or interrupting speech!
        clean_frag = raw_voice_text.strip(" ，,。!！?？\t\n")
        if cmd["intent"] == "unknown" and len(clean_frag) <= 2:
            store.claim_voice_event(epoch, seq, cursor=new_cursor)
            voice_handled.append({"sequence": seq, "intent": "fragment_ignored"})
            continue
        # Hybrid NLU: when fast deterministic rules don't match, delegate natural speech to safe LLM router (draft/query/cancel ONLY — NEVER confirm/approve!)
        if cmd["intent"] in ("unknown", "compose_incomplete"):
            llm_cmd: dict[str, Any] | None = None
            if intent_resolver is not None:
                try:
                    llm_cmd = intent_resolver(raw_voice_text)
                except Exception:
                    llm_cmd = None
            else:
                llm_base, llm_model, llm_key = _resolve_llm_config(env_file)
                if llm_base:
                    llm_cmd = resolve_voice_intent_with_llm(
                        raw_voice_text,
                        llm_base=llm_base,
                        llm_model=llm_model,
                        llm_key=llm_key,
                    )
            if isinstance(llm_cmd, dict) and str(llm_cmd.get("intent") or "") in LLM_ALLOWED_VOICE_INTENTS and llm_cmd.get("intent") != "unknown":
                cmd = llm_cmd
        intent = cmd["intent"]

        if intent == "summary":
            store.claim_voice_event(epoch, seq, cursor=new_cursor)
            cur_pending = store.list_pending(limit=4)
            _, body = format_glasses_digest({}, cur_pending)
            _safe_reply_agent(client, ev, body, "待拍板清单")
            voice_handled.append({"sequence": seq, "intent": "summary"})
        elif intent == "next_item":
            ok_claim, row_n, _, _ = store.atomic_voice_next(epoch, seq, new_cursor)
            if not ok_claim:
                voice_handled.append({"sequence": seq, "intent": "duplicate_event_skipped"})
                continue
            if row_n:
                stage = "【待二次确认】" if row_n["status"] == "awaiting_second_confirm" else f"[{row_n.get('tier', 'L1')}]"
                _notify_hud(
                    client,
                    f"{stage} #{row_n['id']}→{str(row_n['target_chat'])[:12]}",
                    f"摘要：{row_n['summary']}\n拟发：{row_n['draft_reply'][:140]}",
                    duration_s=15.0,
                )
                _safe_reply_agent(client, ev, f"#{row_n['id']} {row_n['target_chat']}：{row_n['draft_reply'][:60]}", "当前待办")
            else:
                _safe_reply_agent(client, ev, "当前没有待拍板事项。", "全部清空")
            voice_handled.append({"sequence": seq, "intent": "next_item", "focused_id": row_n["id"] if row_n else None})
        elif intent == "confirm_focused":
            # Blocker #4: bare voice "确认" consumes ONLY explicit voice_preview_binding (NEVER global focus!)
            bind = store.get_voice_preview_binding()
            if not bind:
                store.claim_voice_event(epoch, seq, cursor=new_cursor)
                active_bg = store.get_latest_active_background_job()
                if active_bg:
                    bg_did = int(active_bg["decision_id"])
                    verb = "发送" if str(active_bg.get("executor") or "") == "poki_wechat" else "派单"
                    _safe_reply_agent(client, ev, f"#{bg_did} 正在后台{verb}中，好了通知你。", "后台处理中")
                    voice_handled.append({"sequence": seq, "intent": "confirm_focused", "status": "already_in_progress", "id": bg_did})
                else:
                    _safe_reply_agent(client, ev, "请先说「下一条」听清内容，或直接说「确认 #编号」。", "需先预览")
                    voice_handled.append({"sequence": seq, "intent": "confirm_focused", "status": "no_voice_preview"})
                continue
            res = action_confirm(
                store, client, outbox_path,
                decision_id=int(bind["decision_id"]),
                expected_revision=int(bind["revision"]),
                expected_status=str(bind["status"]),
                poki_device=poki_device, enable_t3=enable_t3, channel="glasses_voice",
                poki_sender=poki_sender, poki_caller_factory=poki_caller_factory,
                t3_dispatcher=t3_dispatcher, env_file=env_file,
                voice_event_key=ev_key,
                voice_cursor=new_cursor,
                enqueue_execution=enqueue_execution,
            )
            if not store.is_voice_event_seen(epoch, seq):
                store.claim_voice_event(epoch, seq, cursor=new_cursor)
            if "record" in res:
                approved.append(res["record"])
                disp = res["record"].get("dispatch") or {}
                st = disp.get("status")
                if st == "queued_async":
                    ex = str(disp.get("executor") or "")
                    ack_msg = (
                        f"收到，#{res['decision_id']} 后台发送中，好了通知你。"
                        if ex == "poki_wechat"
                        else f"收到，#{res['decision_id']} 已交后台派单，好了通知你。"
                    )
                    _safe_reply_agent(client, ev, ack_msg, "已收到")
                elif st == "awaiting_second_confirm":
                    _safe_reply_agent(client, ev, f"已展示 #{res['decision_id']} 核对内容，再说「确认」即执行。", "请二次确认")
                elif st == "blocked_allowlist":
                    _safe_reply_agent(client, ev, f"#{res['decision_id']} 不在代发白名单，已拦截。", "白名单拦截")
                elif st == "needs_project":
                    _safe_reply_agent(client, ev, f"#{res['decision_id']} 未识别目标项目，请在看板选项目后再确认。", "需选项目")
                else:
                    _safe_reply_agent(client, ev, f"#{res['decision_id']} {_human_voice_status(st)}。", "已处理")
            else:
                store.set_voice_preview_binding(None)
                _safe_reply_agent(client, ev, f"#{bind['decision_id']} 预览已失效，请重新说「下一条」核对。", "预览已失效")
            voice_handled.append({"sequence": seq, "intent": "confirm_focused", "id": res.get("decision_id"), "status": res.get("status")})
        elif intent == "cancel_focused":
            bind = store.get_voice_preview_binding()
            if not bind:
                cur_f = _get_focused_row(store)
                if cur_f:
                    bind = {"decision_id": int(cur_f["id"]), "revision": int(cur_f.get("revision") or 1)}
            if not bind:
                store.claim_voice_event(epoch, seq, cursor=new_cursor)
                _safe_reply_agent(client, ev, "当前没有可取消的事项。", "无待办")
                voice_handled.append({"sequence": seq, "intent": "cancel_focused", "id": None})
                continue
            res = action_cancel(
                store, client,
                decision_id=int(bind["decision_id"]),
                expected_revision=int(bind["revision"]),
                channel="glasses_voice",
                voice_event_key=ev_key,
                voice_cursor=new_cursor,
            )
            if not store.is_voice_event_seen(epoch, seq):
                store.claim_voice_event(epoch, seq, cursor=new_cursor)
            if res.get("decision_id") and not res.get("status"):
                dismissed.append(int(res["decision_id"]))
                _safe_reply_agent(client, ev, f"已跳过 #{res['decision_id']}。", "已跳过")
            else:
                _safe_reply_agent(client, ev, "当前没有可取消的事项。", "无待办")
            voice_handled.append({"sequence": seq, "intent": "cancel_focused", "id": res.get("decision_id")})
        elif intent in {"approve", "confirm_send"}:
            did = cmd["id"]
            rev_draft = str(cmd["revised_draft"]).strip() if cmd.get("revised_draft") else None
            is_second = (intent == "confirm_send") and (rev_draft is None)
            expected_rev_arg: int | None = None
            if is_second:
                # Round-3 P0 fix: numbered voice Step-2 ("确认发送 #A") MUST ALSO verify voice_preview_binding (ID + revision + stage)!
                cur_row = store.get_decision(did)
                bind = store.get_voice_preview_binding()
                bind_matches = (
                    cur_row is not None
                    and bind is not None
                    and int(bind.get("decision_id") or 0) == did
                    and int(bind.get("revision") or 0) == int(cur_row.get("revision") or 1)
                    and str(bind.get("status") or "") == "awaiting_second_confirm"
                    and str(cur_row["status"]) == "awaiting_second_confirm"
                )
                if not bind_matches:
                    if cur_row and cur_row["status"] in ("pending", "awaiting_second_confirm"):
                        store.atomic_claim_voice_and_bind(epoch, seq, new_cursor, cur_row)
                        _notify_hud(
                            client,
                            f"重新核对 #{did}(r{cur_row['revision']})→{str(cur_row['target_chat'])[:12]}",
                            f"{str(cur_row['draft_reply'])[:160]}\n【内容已变更或未语音预览，请再次确认 #{did}】",
                            duration_s=20.0,
                        )
                        _safe_reply_agent(
                            client,
                            ev,
                            f"#{did}(r{cur_row['revision']}) 当前内容：{str(cur_row['draft_reply'])[:55]}。请核对后再说「确认发送 {did}」。",
                            "请先核对新版",
                        )
                        voice_handled.append({"sequence": seq, "intent": intent, "id": did, "status": "repreview_required"})
                    else:
                        store.claim_voice_event(epoch, seq, cursor=new_cursor)
                        _safe_reply_agent(client, ev, f"#{did} 状态不匹配或已完成，未重复执行。", "未命中")
                        voice_handled.append({"sequence": seq, "intent": intent, "id": did, "status": "not_actionable"})
                    continue
                expected_rev_arg = int(bind["revision"])
            expected_status = None if rev_draft is not None else ("awaiting_second_confirm" if is_second else "pending")
            res = action_confirm(
                store, client, outbox_path,
                decision_id=did,
                expected_revision=expected_rev_arg,
                expected_status=expected_status,
                poki_device=poki_device, enable_t3=enable_t3,
                channel="glasses_voice",
                poki_sender=poki_sender, poki_caller_factory=poki_caller_factory,
                t3_dispatcher=t3_dispatcher, env_file=env_file,
                voice_event_key=ev_key,
                voice_cursor=new_cursor,
                revised_draft=rev_draft,
                enqueue_execution=enqueue_execution,
            )
            if not store.is_voice_event_seen(epoch, seq):
                store.claim_voice_event(epoch, seq, cursor=new_cursor)
            if "record" in res:
                approved.append(res["record"])
                disp = res["record"].get("dispatch") or {}
                st = disp.get("status")
                if st == "queued_async":
                    ex = str(disp.get("executor") or "")
                    ack_msg = (
                        f"收到，#{did} 后台发送中，好了通知你。"
                        if ex == "poki_wechat"
                        else f"收到，#{did} 已交后台派单，好了通知你。"
                    )
                    _safe_reply_agent(client, ev, ack_msg, "已收到")
                elif st == "awaiting_second_confirm":
                    _safe_reply_agent(client, ev, f"#{did} 已进入二次确认，核对后说「确认发送 {did}」。", "请二次确认")
                elif st == "reviewed":
                    _safe_reply_agent(client, ev, f"已归档已阅 #{did}。", "已阅")
                else:
                    _safe_reply_agent(client, ev, f"#{did} {_human_voice_status(st)}。", "已处理")
            else:
                _safe_reply_agent(client, ev, f"#{did} 状态不匹配或已完成，未重复执行。", "未命中")
            voice_handled.append({"sequence": seq, "intent": intent, "id": did})
        elif intent == "dismiss":
            did = cmd["id"]
            res = action_cancel(
                store, client, decision_id=did, channel="glasses_voice",
                voice_event_key=ev_key, voice_cursor=new_cursor,
            )
            if not store.is_voice_event_seen(epoch, seq):
                store.claim_voice_event(epoch, seq, cursor=new_cursor)
            if res.get("decision_id") and not res.get("status"):
                dismissed.append(did)
                _safe_reply_agent(client, ev, f"已跳过 #{did}。", "已跳过")
            else:
                _safe_reply_agent(client, ev, f"未找到待拍板项 #{did}。", "未命中")
            voice_handled.append({"sequence": seq, "intent": "dismiss", "id": did})
        elif intent == "create_t3_task":
            instruction = cmd["instruction"]
            proj_name, _ = resolve_project_path("general", instruction)
            # P1-11 fix: include Bridge epoch in synthetic voice dedupe_key so restarts don't swallow valid repeats!
            synthetic = DecisionItem(
                dedupe_key=f"voice-t3-{epoch}-{seq}-{hashlib.sha1(instruction.encode('utf-8')).hexdigest()[:8]}",
                source="glasses_voice",
                project=proj_name or "general",
                action_type="t3_task",
                target_chat="T3-Code",
                summary=instruction[:36],
                draft_reply=instruction,
                priority=1,
                tier="L2",
                risk="low",
            )
            inserted = store.upsert_items([synthetic], voice_event_key=ev_key, voice_cursor=new_cursor, bind_voice_focus=True)
            if not store.is_voice_event_seen(epoch, seq):
                store.claim_voice_event(epoch, seq, cursor=new_cursor)
            if inserted:
                cid = int(inserted[0]["id"])
                proj_hint = f"项目 {proj_name}" if proj_name else "待选项目"
                _safe_reply_agent(
                    client,
                    ev,
                    f"已建 T3 候选 #{cid}（{proj_hint}）：{instruction[:28]}。核对后在看板确认或说「确认」进入派单。",
                    "T3 候选已登记",
                )
            voice_handled.append({"sequence": seq, "intent": "create_t3_task", "decision_id": inserted[0]["id"] if inserted else None})
        elif intent == "compose_wechat":
            spoken_target = cmd["target_spoken"]
            msg_body = cmd["message"]
            if target_resolver is not None:
                resolved = target_resolver(spoken_target)
            else:
                llm_base, llm_model, llm_key = _resolve_llm_config(env_file)
                resolved = resolve_chat_target(spoken_target, llm_base=llm_base, llm_model=llm_model, llm_key=llm_key)
            matched_chat = resolved.get("matched")
            if not matched_chat:
                store.claim_voice_event(epoch, seq, cursor=new_cursor)
                _safe_reply_agent(client, ev, f"未在通讯录匹配到「{spoken_target}」，未发送。", "未找到对象")
                voice_handled.append({"sequence": seq, "intent": "compose_wechat", "matched": None})
            else:
                synthetic = DecisionItem(
                    dedupe_key=f"voice-msg-{epoch}-{seq}-{hashlib.sha1((matched_chat + msg_body).encode('utf-8')).hexdigest()[:8]}",
                    source="glasses_voice",
                    project="general",
                    action_type="wechat_reply",
                    target_chat=str(matched_chat),
                    summary=f"语音口述:{msg_body[:14]}",
                    draft_reply=msg_body,
                    priority=1,
                    tier="L2",
                    risk="high",
                )
                allowlist = load_allowlist()
                if not poki_device:
                    target_status, exec_status, exec_note = "approved", "staged_no_poki_device", "POKI_DEVICE_ID未配置，仅保存草稿"
                elif str(matched_chat).strip() not in allowlist:
                    target_status, exec_status = "approved", "blocked_allowlist"
                    exec_note = f"Target {matched_chat!r} is NOT in allowlist ({sorted(allowlist)})."
                else:
                    target_status, exec_status, exec_note = "awaiting_second_confirm", "awaiting_second_confirm", "high_risk_keyword_guard"

                composed = store.atomic_voice_compose_and_arm(
                    synthetic,
                    target_status=target_status,
                    exec_status=exec_status,
                    exec_note=exec_note,
                    channel="glasses_voice_compose",
                    voice_event_key=ev_key,
                    voice_cursor=new_cursor,
                )
                if not composed:
                    if not store.is_voice_event_seen(epoch, seq):
                        store.claim_voice_event(epoch, seq, cursor=new_cursor)
                else:
                    cid = int(composed["id"])
                    if target_status == "awaiting_second_confirm":
                        # CC P1 fix: reply IMMEDIATELY first (<0.1s) before slow BLE add_todo (up to 15s)!
                        _safe_reply_agent(client, ev, f"已匹配「{matched_chat}」内容：{msg_body[:30]}。请二次确认 #{cid} 发送，不对请跳过。", "请核对真名")
                        todo_id = ""
                        try:
                            todo_res = client.add_todo(f"⚠️高危确认发 #{cid}:{str(matched_chat)[:12]}", important=True)
                            todo_id = str(todo_res.get("eventID") or todo_res.get("id") or "")
                        except Exception:
                            todo_id = ""
                        if todo_id:
                            if not store.attach_confirm_todo(cid, todo_id, expected_revision=1):
                                try:
                                    client.delete_todo(todo_id)
                                except Exception:
                                    pass
                    elif exec_status == "blocked_allowlist":
                        _safe_notify(client, f"未在白名单 #{cid}", "目标未授权代发，请手动回复")
                        _safe_reply_agent(client, ev, f"已识别为「{matched_chat}」，但不在代发白名单，已保存草稿未发送。", "白名单拦截")
                    else:
                        _safe_reply_agent(client, ev, f"已登记发给「{matched_chat}」的草稿 #{cid}。", "已登记")
                    rec = record_approved_action(composed, outbox_path)
                    rec["dispatch"] = {"status": exec_status}
                    approved.append(rec)
                voice_handled.append({"sequence": seq, "intent": "compose_wechat", "matched": matched_chat})
        elif intent == "ping":
            store.claim_voice_event(epoch, seq, cursor=new_cursor)
            q_cnt = len(_active_queue(store))
            _safe_reply_agent(
                client,
                ev,
                f"我在 ✓ 当前待拍板 {q_cnt} 条。可说：待办汇总 / 下一条 / 发消息给谁说啥 / 派给T3…",
                "RayNeo Hub 在线",
            )
            voice_handled.append({"sequence": seq, "intent": "ping"})
        elif intent == "exit_dialog":
            store.claim_voice_event(epoch, seq, cursor=new_cursor)
            # Stop native capture WITHOUT replying so glasses firmware does NOT open another next_round listening loop!
            if hasattr(client, "stop_native_capture"):
                try:
                    client.stop_native_capture(ev)
                except Exception:
                    pass
            if hasattr(client, "close_hud_overlay"):
                try:
                    client.close_hud_overlay()
                except Exception:
                    pass
            if hasattr(client, "stop_teleprompter"):
                try:
                    client.stop_teleprompter()
                except Exception:
                    pass
            voice_handled.append({"sequence": seq, "intent": "exit_dialog"})
        elif intent == "read_full":
            if not store.claim_voice_event(epoch, seq, cursor=new_cursor):
                voice_handled.append({"sequence": seq, "intent": "duplicate_event_skipped"})
                continue
            # P1-7 fix: when running inside watcher, offload T3 fetch + 55s teleprompter handshake to dedicated worker thread!
            if enqueue_read_full is not None:
                enqueue_read_full(ev, cmd.get("id"))
                voice_handled.append({"sequence": seq, "intent": "read_full", "queued": True, "decision_id": cmd.get("id")})
            else:
                read_res = _run_voice_read_full(store, client, ev, cmd.get("id"))
                voice_handled.append(
                    {
                        "sequence": seq,
                        "intent": "read_full",
                        "ok": bool(read_res.get("ok")),
                        "decision_id": read_res.get("decision_id"),
                    }
                )
        elif intent == "compose_incomplete":
            store.claim_voice_event(epoch, seq, cursor=new_cursor)
            _safe_reply_agent(
                client,
                ev,
                "没听全对象或内容，请说：发消息给【谁】说【什么】。",
                "请补充内容",
            )
            voice_handled.append({"sequence": seq, "intent": "compose_incomplete"})
        else:
            store.claim_voice_event(epoch, seq, cursor=new_cursor)
            spoken = str(ev.get("text") or "").strip()[:18]
            _safe_reply_agent(
                client,
                ev,
                f"已收到「{spoken}」，未命中指令。可说：待办汇总 / 下一条 / 确认 / 发消息给谁说啥 / 派给T3…",
                "未识别指令",
            )
            voice_handled.append({"sequence": seq, "intent": "unknown_replied"})

    if not ev_resp.get("events") and new_cursor > last_cursor:
        final_cursor = store.advance_cursor_if_epoch(epoch, new_cursor)
    else:
        final_cursor = int(store.get_kv("agent_cursor", "0") or "0")
    return {"approved": approved, "dismissed": dismissed, "voice_handled": voice_handled, "cursor": final_cursor}


_HUB_VOICE_CANDIDATE_RE = re.compile(
    r"(微信|发消息|发条消息|发个消息|发一句|发信息|回复|转告|告诉|说一声|说一下|发给|给.{1,14}(?:发|说)"
    r"|确认|跳过|取消|下一条|待拍板|待办汇总|今日简报|今日总结|会议总结|会议待办|会议纪要|飞书待办|飞书任务"
    r"|错过了什么|错过什么|谁找我了|谁找过我|发了什么|发了啥|说了什么|说了啥|知道了|我来回|推草稿|提醒我回|给\s*ai|交给\s*ai"
    r"|队列|念全文|展开全文|读全文|文件传输助手|已完成|已处理"
    r"|(?<![a-z0-9])t3(?![a-z0-9])|派单|派个任务|查代码|修\s*bug|改代码)",
    re.IGNORECASE,
)


def _looks_like_hub_voice_candidate(raw_text: str) -> bool:
    """Fast 0ms filter so normal open-domain Q&A passes straight through to upstream chat LLM."""
    cleaned = (raw_text or "").strip()
    if not cleaned:
        return False
    if _HUB_VOICE_CANDIDATE_RE.search(cleaned):
        return True
    try:
        for name in load_allowlist():
            if name and len(name) >= 2 and name in cleaned:
                return True
    except Exception:
        pass
    return False


def handle_external_voice_command(
    store: HubStore,
    client: Any,
    raw_text: str,
    *,
    outbox_path: Path = DEFAULT_OUTBOX,
    poki_device: str | None = None,
    enable_t3: bool = False,
    poki_sender: Callable[..., dict[str, Any]] = send_wechat_guarded,
    poki_caller_factory: Callable[[], Any] = PokiCLICaller,
    t3_dispatcher: Callable[..., dict[str, Any]] = dispatch_t3_task,
    target_resolver: Callable[[str], dict[str, Any]] | None = None,
    intent_resolver: Callable[[str], dict[str, Any] | None] | None = None,
    enqueue_execution: Callable[[int], None] | None = None,
    env_file: Path = DEFAULT_ENV_FILE,
    source: str = "glasses_voice_http",
    vip_config_path: Path = DEFAULT_VIP_RADAR_FILE,
    decrypted_dir: Path = DEFAULT_VAULT_DECRYPTED_DIR,
    swato_json: Path = DEFAULT_SWATO_LATEST,
    notifier: Any = None,
) -> dict[str, Any]:
    """Process one voice utterance from an external gateway (e.g. LovelyRayNeoio /v1/chat/completions).

    Returns {"handled": bool, "intent": str, "reply": str, ...}.
    When handled=False, callers should transparently forward the request to the upstream general LLM.
    Preserves ALL safety invariants: deterministic Step-2 confirmation, voice_preview_binding, allowlist,
    Scheme-A async enqueue, and hard-blocking LLM from returning confirm_send/approve/confirm_focused.
    """
    text = (raw_text or "").strip()
    if not text:
        return {"handled": False, "intent": "empty", "reply": ""}

    cmd = parse_voice_command(text)
    if cmd["intent"] in ("unknown", "compose_incomplete") and _looks_like_hub_voice_candidate(text):
        llm_cmd: dict[str, Any] | None = None
        if intent_resolver is not None:
            try:
                llm_cmd = intent_resolver(text)
            except Exception:
                llm_cmd = None
        else:
            llm_base, llm_model, llm_key = _resolve_llm_config(env_file)
            if llm_base:
                llm_cmd = resolve_voice_intent_with_llm(
                    text,
                    llm_base=llm_base,
                    llm_model=llm_model,
                    llm_key=llm_key,
                )
        if isinstance(llm_cmd, dict) and str(llm_cmd.get("intent") or "") in LLM_ALLOWED_VOICE_INTENTS and llm_cmd.get("intent") != "unknown":
            cmd = llm_cmd

    intent = str(cmd.get("intent") or "unknown")
    if intent == "unknown":
        return {"handled": False, "intent": "chat_passthrough", "reply": ""}

    if intent == "vip_missed":
        res_vip = query_missed_vip(
            store,
            vip_config_path=vip_config_path,
            decrypted_dir=decrypted_dir,
            swato_json=swato_json,
            try_refresh=True,
        )
        return {"handled": True, "intent": "vip_missed", **res_vip}

    if intent == "vip_named":
        res_named = query_named_vip(
            store,
            str(cmd.get("target_spoken") or ""),
            vip_config_path=vip_config_path,
            decrypted_dir=decrypted_dir,
            swato_json=swato_json,
            try_refresh=True,
        )
        return {"handled": True, "intent": "vip_named", **res_named}

    if intent == "vip_triage":
        eff_notifier = notifier if notifier is not None else (client if hasattr(client, "send_notification") else HubNotifier(env_file=env_file))
        res_tr = handle_vip_triage_action(
            store,
            action=str(cmd.get("action") or "ack"),
            index=cmd.get("index"),
            notifier=eff_notifier,
        )
        return {"handled": True, "intent": "vip_triage", **res_tr}

    if intent == "summary":
        scope = str(cmd.get("scope") or "all")
        proj = str(cmd.get("project") or "")
        store.log_usage_event(f"summary_{scope}", target=proj)
        body = build_spoken_brief(store, scope=scope, project_filter=proj, max_chars=130)
        return {"handled": True, "intent": "summary", "scope": scope, "project": proj, "reply": body}

    if intent == "next_item":
        res_next = action_next(store, client=None)
        row_n = res_next.get("row")
        if row_n:
            store.set_voice_preview_binding(row_n)
            reply = f"#{row_n['id']} {row_n['target_chat']}：{str(row_n['draft_reply'])[:80]}。确认请说「确认」，跳过请说「取消」。"
            return {"handled": True, "intent": "next_item", "focused_id": int(row_n["id"]), "reply": reply}
        store.set_voice_preview_binding(None)
        return {"handled": True, "intent": "next_item", "focused_id": None, "reply": "当前没有待拍板事项。"}

    if intent == "confirm_focused":
        bind = store.get_voice_preview_binding()
        if not bind:
            active_bg = store.get_latest_active_background_job()
            if active_bg:
                bg_did = int(active_bg["decision_id"])
                verb = "发送" if str(active_bg.get("executor") or "") == "poki_wechat" else "派单"
                return {
                    "handled": True,
                    "intent": "confirm_focused",
                    "status": "already_in_progress",
                    "decision_id": bg_did,
                    "reply": f"#{bg_did} 正在后台{verb}中，好了通知你。",
                }
            return {
                "handled": True,
                "intent": "confirm_focused",
                "status": "no_voice_preview",
                "reply": "当前没有待确认内容，请先说「下一条」或直接说要发给谁什么消息。",
            }
        res = action_confirm(
            store, client, outbox_path,
            decision_id=int(bind["decision_id"]),
            expected_revision=int(bind["revision"]),
            expected_status=str(bind["status"]),
            poki_device=poki_device,
            enable_t3=enable_t3,
            channel="glasses_voice",
            poki_sender=poki_sender,
            poki_caller_factory=poki_caller_factory,
            t3_dispatcher=t3_dispatcher,
            env_file=env_file,
            enqueue_execution=enqueue_execution,
        )
        if "record" in res:
            disp = res["record"].get("dispatch") or {}
            st = disp.get("status")
            did = int(res["decision_id"])
            if st == "queued_async":
                ex = str(disp.get("executor") or "")
                reply = (
                    f"收到，#{did} 后台发送中，好了通知你。"
                    if ex == "poki_wechat"
                    else f"收到，#{did} 已交后台派单，好了通知你。"
                )
            elif st == "awaiting_second_confirm":
                reply = f"已核对 #{did}，再说「确认」即执行。"
            elif st == "blocked_allowlist":
                reply = f"#{did} 不在代发白名单，已拦截。"
            elif st == "needs_project":
                reply = f"#{did} 未识别目标项目，请在看板选项目后再确认。"
            else:
                reply = f"#{did} {_human_voice_status(st)}。"
            return {"handled": True, "intent": "confirm_focused", "decision_id": did, "status": st, "reply": reply}
        store.set_voice_preview_binding(None)
        return {
            "handled": True,
            "intent": "confirm_focused",
            "status": res.get("status") or "stale",
            "reply": f"#{bind['decision_id']} 预览已失效，请重新说「下一条」核对。",
        }

    if intent == "cancel_focused":
        bind = store.get_voice_preview_binding()
        if not bind:
            cur_f = _get_focused_row(store)
            if cur_f:
                bind = {"decision_id": int(cur_f["id"]), "revision": int(cur_f.get("revision") or 1)}
        if not bind:
            return {"handled": True, "intent": "cancel_focused", "reply": "当前没有可取消的事项。"}
        res = action_cancel(
            store, client,
            decision_id=int(bind["decision_id"]),
            expected_revision=int(bind["revision"]),
            channel="glasses_voice",
        )
        if res.get("decision_id") and not res.get("status"):
            return {"handled": True, "intent": "cancel_focused", "decision_id": int(res["decision_id"]), "reply": f"已跳过 #{res['decision_id']}。"}
        return {"handled": True, "intent": "cancel_focused", "reply": "当前没有可取消的事项。"}

    if intent in {"approve", "confirm_send"}:
        did = int(cmd["id"])
        rev_draft = str(cmd["revised_draft"]).strip() if cmd.get("revised_draft") else None
        is_second = (intent == "confirm_send") and (rev_draft is None)
        expected_rev_arg: int | None = None
        if is_second:
            cur_row = store.get_decision(did)
            bind = store.get_voice_preview_binding()
            bind_matches = (
                cur_row is not None
                and bind is not None
                and int(bind.get("decision_id") or 0) == did
                and int(bind.get("revision") or 0) == int(cur_row.get("revision") or 1)
                and str(bind.get("status") or "") == "awaiting_second_confirm"
                and str(cur_row["status"]) == "awaiting_second_confirm"
            )
            if not bind_matches:
                if cur_row and cur_row["status"] in ("pending", "awaiting_second_confirm"):
                    store.set_voice_preview_binding(cur_row)
                    return {
                        "handled": True,
                        "intent": intent,
                        "decision_id": did,
                        "status": "repreview_required",
                        "reply": f"#{did} 当前内容：{str(cur_row['draft_reply'])[:60]}。核对无误请再说「确认发送 {did}」。",
                    }
                return {"handled": True, "intent": intent, "decision_id": did, "status": "not_actionable", "reply": f"#{did} 状态不匹配或已完成，未重复执行。"}
            expected_rev_arg = int(bind["revision"])
        expected_status = None if rev_draft is not None else ("awaiting_second_confirm" if is_second else "pending")
        res = action_confirm(
            store, client, outbox_path,
            decision_id=did,
            expected_revision=expected_rev_arg,
            expected_status=expected_status,
            poki_device=poki_device,
            enable_t3=enable_t3,
            channel="glasses_voice",
            poki_sender=poki_sender,
            poki_caller_factory=poki_caller_factory,
            t3_dispatcher=t3_dispatcher,
            env_file=env_file,
            revised_draft=rev_draft,
            enqueue_execution=enqueue_execution,
        )
        if "record" in res:
            disp = res["record"].get("dispatch") or {}
            st = disp.get("status")
            if st == "queued_async":
                ex = str(disp.get("executor") or "")
                reply = (
                    f"收到，#{did} 后台发送中，好了通知你。"
                    if ex == "poki_wechat"
                    else f"收到，#{did} 已交后台派单，好了通知你。"
                )
            elif st == "awaiting_second_confirm":
                reply = f"#{did} 已进入二次确认，核对后说「确认发送 {did}」。"
            elif st == "reviewed":
                reply = f"已归档已阅 #{did}。"
            else:
                reply = f"#{did} {_human_voice_status(st)}。"
            return {"handled": True, "intent": intent, "decision_id": did, "status": st, "reply": reply}
        return {"handled": True, "intent": intent, "decision_id": did, "status": res.get("status"), "reply": f"#{did} 状态不匹配或已完成，未重复执行。"}

    if intent == "dismiss":
        did = int(cmd["id"])
        res = action_cancel(store, client, decision_id=did, channel="glasses_voice")
        if res.get("decision_id") and not res.get("status"):
            return {"handled": True, "intent": "dismiss", "decision_id": did, "reply": f"已跳过 #{did}。"}
        return {"handled": True, "intent": "dismiss", "decision_id": did, "reply": f"未找到待拍板项 #{did}。"}

    if intent == "create_t3_task":
        instruction = str(cmd["instruction"]).strip()
        proj_name, _ = resolve_project_path("general", instruction)
        nonce = hashlib.sha1(f"{time.time_ns()}:{instruction}".encode("utf-8")).hexdigest()[:12]
        synthetic = DecisionItem(
            dedupe_key=f"ext-t3-{nonce}",
            source=source,
            project=proj_name or "general",
            action_type="t3_task",
            target_chat="T3-Code",
            summary=instruction[:36],
            draft_reply=instruction,
            priority=1,
            tier="L2",
            risk="low",
        )
        inserted = store.upsert_items([synthetic], bind_voice_focus=True)
        if inserted:
            cid = int(inserted[0]["id"])
            proj_hint = f"项目 {proj_name}" if proj_name else "待选项目"
            return {
                "handled": True,
                "intent": "create_t3_task",
                "decision_id": cid,
                "reply": f"已建 T3 候选 #{cid}（{proj_hint}）：{instruction[:32]}。核对后说「确认」即派单。",
            }
        return {"handled": True, "intent": "create_t3_task", "reply": "任务已登记。"}

    if intent == "compose_wechat":
        spoken_target = str(cmd["target_spoken"])
        msg_body = str(cmd["message"])
        if target_resolver is not None:
            resolved = target_resolver(spoken_target)
        else:
            llm_base, llm_model, llm_key = _resolve_llm_config(env_file)
            resolved = resolve_chat_target(spoken_target, llm_base=llm_base, llm_model=llm_model, llm_key=llm_key)
        matched_chat = resolved.get("matched")
        if not matched_chat:
            return {"handled": True, "intent": "compose_wechat", "matched": None, "reply": f"未在通讯录匹配到「{spoken_target}」，未发送。"}
        nonce = hashlib.sha1(f"{time.time_ns()}:{matched_chat}:{msg_body}".encode("utf-8")).hexdigest()[:12]
        synthetic = DecisionItem(
            dedupe_key=f"ext-msg-{nonce}",
            source=source,
            project="general",
            action_type="wechat_reply",
            target_chat=str(matched_chat),
            summary=f"语音口述:{msg_body[:14]}",
            draft_reply=msg_body,
            priority=1,
            tier="L2",
            risk="high",
        )
        allowlist = load_allowlist()
        if not poki_device:
            target_status, exec_status, exec_note = "approved", "staged_no_poki_device", "POKI_DEVICE_ID未配置，仅保存草稿"
        elif str(matched_chat).strip() not in allowlist:
            target_status, exec_status = "approved", "blocked_allowlist"
            exec_note = f"Target {matched_chat!r} is NOT in allowlist ({sorted(allowlist)})."
        else:
            target_status, exec_status, exec_note = "awaiting_second_confirm", "awaiting_second_confirm", "high_risk_keyword_guard"

        composed = store.atomic_voice_compose_and_arm(
            synthetic,
            target_status=target_status,
            exec_status=exec_status,
            exec_note=exec_note,
            channel="glasses_voice_compose",
            voice_event_key=None,
            voice_cursor=None,
        )
        if not composed:
            return {"handled": True, "intent": "compose_wechat", "matched": matched_chat, "reply": "该消息草稿已登记，请勿重复提交。"}
        cid = int(composed["id"])
        rec = record_approved_action(composed, outbox_path)
        rec["dispatch"] = {"status": exec_status}
        if target_status == "awaiting_second_confirm":
            reply = f"已匹配「{matched_chat}」，内容：{msg_body[:40]}。请说「确认」立即发送 #{cid}，不对请说「取消」。"
        elif exec_status == "blocked_allowlist":
            reply = f"已识别为「{matched_chat}」，但不在代发白名单，已保存草稿未发送。"
        else:
            reply = f"已登记发给「{matched_chat}」的草稿 #{cid}。"
        return {"handled": True, "intent": "compose_wechat", "decision_id": cid, "matched": matched_chat, "status": exec_status, "reply": reply}

    if intent == "read_full":
        doc = store.get_readable_doc(cmd.get("id"))
        if not doc:
            return {"handled": True, "intent": "read_full", "reply": "当前没有可展开的长文内容。"}
        title = str(doc.get("title") or "详情")
        body_txt = str(doc.get("text") or "").strip()
        return {"handled": True, "intent": "read_full", "reply": f"{title}：{body_txt[:260]}"}

    if intent == "ping":
        q_cnt = len(_active_queue(store))
        return {
            "handled": True,
            "intent": "ping",
            "reply": f"RayNeo Hub 在线，当前待拍板 {q_cnt} 条。可以直接说发微信给谁说什么，或者说下一条。",
        }

    if intent == "exit_dialog":
        return {"handled": True, "intent": "exit_dialog", "reply": "好的，已结束。"}

    if intent == "compose_incomplete":
        return {"handled": True, "intent": "compose_incomplete", "reply": "没听全对象或内容，请说：给谁发消息说什么。"}

    return {"handled": False, "intent": "chat_passthrough", "reply": ""}


def build_evening_report(
    store: HubStore,
    date_str: str | None = None,
    reports_dir: Path = DEFAULT_REPORTS_DIR,
) -> dict[str, Any]:
    day = date_str or datetime.now().strftime("%Y-%m-%d")
    rows = store.list_for_date(day)
    l0_archived = [r for r in rows if r["status"] == "archived_l0"]
    sent_poki = [r for r in rows if r.get("execution_status") == "sent_poki"]
    dispatched_t3 = [r for r in rows if str(r.get("execution_status") or "").startswith(("dispatched_t3", "t3_done", "t3_running", "t3_waiting_input"))]
    degraded = [
        r for r in rows
        if r.get("execution_status") in {"degraded_manual_draft", "degraded_circuit_open", "blocked_allowlist", "t3_failed", "t3_outcome_unknown", "outcome_unknown"}
    ]
    pending_l1 = store.list_pending(limit=50, tiers=("L1",))
    pending_l2 = store.list_pending(limit=50, tiers=("L2",))
    push_count = store.daily_push_count(day)
    breaker_open = store.is_poki_breaker_open()

    lines = [
        f"# RayNeo Hub 晚间复盘（{day}）",
        "",
        f"- **今日推送打断**：`{push_count} / {DEFAULT_DAILY_GLASSES_CAP}` 次",
        f"- **静默归档 L0**：{len(l0_archived)} 条（未打扰）",
        f"- **已代发微信（Poki）**：{len(sent_poki)} 条",
        f"- **已派单 T3 线程**：{len(dispatched_t3)} 条",
        f"- **降级/未代发转人工**：{len(degraded)} 条（熔断状态：{'已开启' if breaker_open else '正常'}）",
        f"- **剩余待处理**：L2={len(pending_l2)} / L1={len(pending_l1)}",
        "",
    ]
    if sent_poki:
        lines.append("## 已代发微信明细（抽查留底）")
        for r in sent_poki:
            lines.append(f"- `#{r['id']}` → **{r['target_chat']}**：{r['draft_reply']}（留底：`{r.get('execution_note') or '-'}`）")
        lines.append("")
    if degraded:
        lines.append("## 未代发 / 需人工核对")
        for r in degraded:
            lines.append(f"- `#{r['id']}` **{r['target_chat']}**（{r.get('execution_status')}）：{r.get('execution_note')}")
        lines.append("")
    if dispatched_t3:
        lines.append("## T3 派单进展")
        for r in dispatched_t3:
            lines.append(f"- `#{r['id']}` [{r['project']}] ({r.get('execution_status')}) {r['summary']}：{r.get('execution_note')}")
        lines.append("")

    md = "\n".join(lines).strip() + "\n"
    reports_dir.mkdir(parents=True, exist_ok=True)
    dated_path = reports_dir / f"{day}-evening.md"
    latest_path = reports_dir / "latest-evening.md"
    dated_path.write_text(md, encoding="utf-8")
    latest_path.write_text(md, encoding="utf-8")

    glasses_title = f"晚间复盘 {day[5:]}"
    glasses_body = (
        f"打断{push_count}/{DEFAULT_DAILY_GLASSES_CAP}｜静默L0:{len(l0_archived)}\n"
        f"微信已发:{len(sent_poki)} T3派单:{len(dispatched_t3)}\n"
        f"转人工:{len(degraded)} 待看L2:{len(pending_l2)}/L1:{len(pending_l1)}"
    )
    if breaker_open:
        glasses_body += "\n⚠️ Poki连续失败已熔断"
    return {
        "date": day,
        "daily_push_count": push_count,
        "l0_archived": len(l0_archived),
        "sent_poki": len(sent_poki),
        "dispatched_t3": len(dispatched_t3),
        "degraded_count": len(degraded),
        "poki_breaker_open": breaker_open,
        "pending_l2": len(pending_l2),
        "pending_l1": len(pending_l1),
        "report_path": str(dated_path),
        "glasses_title": glasses_title,
        "glasses_body": glasses_body,
    }


def _write_sync_report(out: dict[str, Any], name: str, reports_dir: Path = DEFAULT_REPORTS_DIR) -> str:
    reports_dir.mkdir(parents=True, exist_ok=True)
    json_path = reports_dir / f"latest-{name}.json"
    md_path = reports_dir / f"latest-{name}.md"
    json_path.write_text(json.dumps(out, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    tb = out.get("tier_breakdown") or {}
    lines = [
        f"# RayNeo Hub 同步摘要（{name} · {datetime.now().strftime('%Y-%m-%d %H:%M')}）",
        "",
        f"- 分诊状态：`{out.get('llm_note') or 'OK'}`",
        f"- 分级统计：L2={tb.get('L2', 0)} / L1={tb.get('L1', 0)} / L0={tb.get('L0', 0)}",
        "",
    ]
    rows = out.get("pending_top5") or out.get("refined_items") or []
    for r in rows:
        prefix = f"#{r['id']} " if "id" in r else ""
        lines.append(f"- [{r.get('tier')}] {prefix}**{r.get('target_chat')}**（{r.get('action_type')}）：{r.get('summary')}")
    md_path.write_text("\n".join(lines).strip() + "\n", encoding="utf-8")
    return str(json_path)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="RayNeo Hub Unified Approval, Triage & T3 Callback Hub")
    parser.add_argument("--db", type=Path, default=DEFAULT_DB)
    parser.add_argument("--outbox", type=Path, default=DEFAULT_OUTBOX)
    parser.add_argument("--swato-json", type=Path, default=DEFAULT_SWATO_LATEST)
    parser.add_argument("--env-file", type=Path, default=DEFAULT_ENV_FILE)
    parser.add_argument("--reports-dir", type=Path, default=DEFAULT_REPORTS_DIR)
    sub = parser.add_subparsers(dest="cmd", required=True)

    sub.add_parser("doctor", help="Check push channels, OpenRayneoBridge, swato-watch, and T3 jobs")

    p_sync = sub.add_parser("sync", help="Ingest WeChat digest, triage via LLM, and push L2 (or --include-l1)")
    p_sync.add_argument("--dry-run", action="store_true")
    p_sync.add_argument("--no-notify", action="store_true")
    p_sync.add_argument("--include-l1", action="store_true")
    p_sync.add_argument("--max-todos", type=int, default=5)
    p_sync.add_argument("--daily-cap", type=int, default=DEFAULT_DAILY_GLASSES_CAP)
    p_sync.add_argument("--write-report", default="")

    p_watch = sub.add_parser("watch", help="Run T3 job callback reconciler + optional OpenRayneo direct bridge poll")
    p_watch.add_argument("--interval", type=float, default=0.5)
    p_watch.add_argument("--reconcile-interval", type=float, default=20.0)
    p_watch.add_argument("--once", action="store_true")
    p_watch.add_argument("--poki-device", default="", help="iPhone UDID (falls back to POKI_DEVICE_ID in env)")
    p_watch.add_argument("--enable-t3", action="store_true", help="Allow dispatching approved t3_task to T3 CLI")
    p_watch.add_argument("--sync-records", action="store_true", help="Also poll OpenRayneo :8767 synced phone records")

    p_eve = sub.add_parser("evening-report", help="Generate 18:30 trust-building audit summary")
    p_eve.add_argument("--date", default="")
    p_eve.add_argument("--dry-run", action="store_true")
    p_eve.add_argument("--no-notify", action="store_true")

    p_enq = sub.add_parser("enqueue", help="Enqueue one external decision item into hub.db")
    p_enq.add_argument("--dedupe-key", required=True)
    p_enq.add_argument("--source", required=True)
    p_enq.add_argument("--project", default="general")
    p_enq.add_argument("--action-type", default="review_only", choices=("wechat_reply", "t3_task", "review_only"))
    p_enq.add_argument("--target-chat", default="")
    p_enq.add_argument("--summary", required=True)
    p_enq.add_argument("--draft-reply", default="")
    p_enq.add_argument("--tier", default="L1", choices=("L0", "L1", "L2"))
    p_enq.add_argument("--risk", default="low", choices=("low", "high"))

    p_act = sub.add_parser("action", help="Mac hotkey / floating HUD / remote control")
    p_act.add_argument("verb", choices=("next", "confirm", "cancel", "status", "snapshot", "focus", "update-draft", "set-project", "read-full", "stop-reader"))
    p_act.add_argument("--id", type=int, default=0, help="Exact decision ID")
    p_act.add_argument("--revision", type=int, default=0, help="Expected revision for optimistic locking")
    p_act.add_argument("--expected-status", default="", help="Expected state (pending|awaiting_second_confirm)")
    p_act.add_argument("--text", default="", help="Updated draft reply for update-draft")
    p_act.add_argument("--project", default="", help="Target project for set-project")
    p_act.add_argument("--poki-device", default="", help="iPhone UDID (falls back to POKI_DEVICE_ID in env)")
    p_act.add_argument("--enable-t3", action="store_true", help="Explicitly allow dispatching t3_task")
    p_act.add_argument("--channel", default="mac_hotkey")

    p_push = sub.add_parser("test-push", help="Send one test push via Android ntfy / Webhook / Bark / OpenRayneo")
    p_push.add_argument("--title", default="RayNeo Hub 推送连通")
    p_push.add_argument("--body", default="已接通手机推镜 + T3 回调 + 安全代发 ✓")

    sub.add_parser("reconcile-jobs", help="Poll active T3 threads and push completion/waiting callbacks")
    sub.add_parser("sync-records", help="Ingest new phone recordings synced from OpenRayneo Android (:8767)")

    p_ext = sub.add_parser("sync-external", help="Sync Feishu active tasks & configured GitHub meeting-todo issues into hub.db")
    p_ext.add_argument("--grok-repo", default=DEFAULT_GROK_BUS_REPO)
    p_ext.add_argument("--meeting-label", default="meeting-todo")

    p_prune = sub.add_parser("prune-source", help="Mark stale pending items of a given source not in --keep-keys as resolved_externally")
    p_prune.add_argument("--source", required=True)
    p_prune.add_argument("--keep-keys", nargs="*", default=[])
    p_prune.add_argument("--reason", default="已闭环或结项，自动归档")

    p_radar = sub.add_parser("radar", help="P0 VIP radar local scan (missed cursor delta or named VIP)")
    p_radar.add_argument("--who", default="", help="Query one VIP by name or alias")
    p_radar.add_argument("--vip-config", type=Path, default=DEFAULT_VIP_RADAR_FILE)

    p_vip = sub.add_parser("vip", help="Manage fixed VIP radar list (~/.config/rayneo-hub/vip-radar.json)")
    p_vip.add_argument("verb", choices=("list", "add"))
    p_vip.add_argument("--name", default="")
    p_vip.add_argument("--aliases", default="", help="Comma-separated spoken aliases")
    p_vip.add_argument("--kind", default="auto", choices=("auto", "dm", "group"))
    p_vip.add_argument("--project", default="general")
    p_vip.add_argument("--priority", type=int, default=1)
    p_vip.add_argument("--passive-push", action="store_true")
    p_vip.add_argument("--vip-config", type=Path, default=DEFAULT_VIP_RADAR_FILE)

    p_stats = sub.add_parser("stats", help="Show 14-day empirical P0 usage scorecard (keep/cut validator)")
    p_stats.add_argument("--days", type=int, default=14)

    p_ing = sub.add_parser("ingest-lifelog", help="Triage meeting/phone transcript text into pending candidates")
    p_ing.add_argument("--title", default="全天智记")
    p_ing.add_argument("--source", default="lifelog_cli")
    p_ing.add_argument("--text", default="", help="Transcript text (or read stdin if omitted)")

    args = parser.parse_args(argv)
    store = HubStore(args.db)
    try:
        if args.cmd == "doctor":
            notifier = HubNotifier(env_file=args.env_file)
            llm_base, llm_model, _ = _resolve_llm_config(args.env_file)
            report: dict[str, Any] = {
                "swato_watch_exists": args.swato_json.exists(),
                "db": str(args.db),
                "push_channels": notifier.active_channels,
                "ntfy_configured": bool(notifier.ntfy_url),
                "hub_public_base_url_configured": bool(get_config("HUB_PUBLIC_BASE_URL", "", args.env_file)),
                "poki_device_configured": bool(get_config("POKI_DEVICE_ID", "", args.env_file)),
                "wechat_sender_backend": get_config("WECHAT_SENDER_BACKEND", "poki", args.env_file) or "poki",
                "vscreen_configured": DEFAULT_VSCREEN_ENV_FILE.is_file(),
                "wechat_sender_device": resolve_wechat_sender_device(None, args.env_file) or "(not set)",
                "llm_base": llm_base or "(not set)",
                "llm_model": llm_model,
                "daily_push_count": store.daily_push_count(),
                "daily_cap": DEFAULT_DAILY_GLASSES_CAP,
                "daily_t3_count": store.daily_t3_count(),
                "daily_t3_cap": _parse_daily_t3_cap(args.env_file),
                "poki_breaker_open": store.is_poki_breaker_open(),
                "pending_l2": len(store.list_pending(limit=50, tiers=("L2",))),
                "pending_l1": len(store.list_pending(limit=50, tiers=("L1",))),
                "awaiting_second_confirm": len(store.list_awaiting_second_confirm(limit=50)),
                "active_t3_jobs": len(store.list_active_t3_jobs()),
            }
            print(json.dumps(report, ensure_ascii=False, indent=2))
            return 0

        if args.cmd == "enqueue":
            item = DecisionItem(
                dedupe_key=args.dedupe_key,
                source=args.source,
                project=args.project,
                action_type=args.action_type,
                target_chat=args.target_chat or args.project,
                summary=args.summary[:36],
                draft_reply=args.draft_reply[:180],
                priority=1 if args.tier == "L2" else 2,
                tier=args.tier,
                risk=args.risk,
            )
            inserted = store.upsert_items([item])
            print(json.dumps({"inserted": len(inserted), "item": inserted[0] if inserted else None}, ensure_ascii=False, indent=2))
            return 0

        if args.cmd == "action":
            if args.verb == "snapshot":
                print(json.dumps(build_board_snapshot(store, args.env_file), ensure_ascii=False))
                return 0
            if args.verb == "update-draft":
                res = action_update_draft(store, args.id, args.text, expected_revision=args.revision or None)
                print(json.dumps(res, ensure_ascii=False))
                return 0 if res.get("ok") else 1
            if args.verb == "set-project":
                res = action_update_project(store, args.id, args.project, expected_revision=args.revision or None)
                print(json.dumps(res, ensure_ascii=False))
                return 0 if res.get("ok") else 1
            if args.verb == "status":
                f = _get_focused_row(store)
                q = _active_queue(store)
                print(json.dumps({"focused": f, "queue_count": len(q), "ids": [r["id"] for r in q]}, ensure_ascii=False, indent=2))
                return 0
            notifier = HubNotifier(env_file=args.env_file)
            if args.verb == "read-full":
                res = action_read_full(store, notifier, decision_id=args.id or None)
                print(json.dumps(res, ensure_ascii=False, indent=2))
                return 0 if res.get("ok") else 1
            if args.verb == "stop-reader":
                res = notifier.stop_teleprompter()
                print(json.dumps({"action": "stop-reader", **res}, ensure_ascii=False, indent=2))
                return 0 if res.get("stopped") else 1
            if args.verb == "focus":
                print(json.dumps(action_focus(store, args.id, notifier), ensure_ascii=False))
                return 0
            if args.verb == "next":
                print(json.dumps(action_next(store, notifier), ensure_ascii=False, indent=2))
                return 0
            if args.verb == "cancel":
                res = action_cancel(
                    store,
                    notifier,
                    decision_id=args.id or None,
                    expected_revision=args.revision or None,
                    expected_status=args.expected_status.strip() or None,
                    channel=args.channel,
                )
                print(json.dumps(res, ensure_ascii=False, indent=2))
                # P2-3 fix: exit non-zero on stale_revision / stale_state / not_actionable so Mac HUD never fakes success!
                return 1 if res.get("status") in ("stale_revision", "stale_state", "not_actionable", "conflict_retry") else 0
            if args.verb == "confirm":
                poki_dev = resolve_wechat_sender_device(args.poki_device, args.env_file)
                enable_t3 = args.enable_t3 or (get_config("HUB_ENABLE_T3", "", args.env_file) == "1")
                res = action_confirm(
                    store,
                    notifier,
                    args.outbox,
                    decision_id=args.id or None,
                    expected_revision=args.revision or None,
                    expected_status=args.expected_status.strip() or None,
                    poki_device=poki_dev,
                    enable_t3=enable_t3,
                    channel=args.channel,
                    env_file=args.env_file,
                )
                print(json.dumps(res, ensure_ascii=False, indent=2))
                return 1 if res.get("status") in (
                    "stale_revision",
                    "stale_state",
                    "not_actionable",
                    "not_found",
                    "conflict_retry",
                    "duplicate_event",
                    "empty_draft",
                ) else 0

        if args.cmd == "test-push":
            notifier = HubNotifier(env_file=args.env_file)
            res = notifier.send_notification(args.title, args.body, urgent=True)
            print(json.dumps({"active_channels": notifier.active_channels, "result": res}, ensure_ascii=False, indent=2))
            return 0 if res.get("ok") else 1

        if args.cmd == "reconcile-jobs":
            notifier = HubNotifier(env_file=args.env_file)
            try:
                or_client = OpenRayneoClient(env_file=args.env_file, timeout=2.0)
            except Exception:
                or_client = None
            res = reconcile_jobs(store, notifier, openrayneo_client=or_client, env_file=args.env_file)
            print(json.dumps(res, ensure_ascii=False, indent=2))
            return 0

        if args.cmd == "sync-records":
            notifier = HubNotifier(env_file=args.env_file)
            client = OpenRayneoClient(env_file=args.env_file, timeout=5.0)
            res = sync_openrayneo_records(store, client, env_file=args.env_file, notifier=notifier)
            print(json.dumps(res, ensure_ascii=False, indent=2))
            return 0 if res.get("ok") else 1

        if args.cmd == "sync-external":
            res = sync_external_sources(
                store,
                reports_dir=args.reports_dir,
                grok_repo=args.grok_repo,
                meeting_label=args.meeting_label,
            )
            print(json.dumps(res, ensure_ascii=False, indent=2))
            return 0

        if args.cmd == "prune-source":
            keep_set = {str(k).strip() for k in (args.keep_keys or []) if str(k).strip()}
            now_iso = datetime.now().isoformat(timespec="seconds")
            pruned: list[int] = []
            with store._tx():
                rows = store.conn.execute(
                    "SELECT id, dedupe_key FROM decisions WHERE source = ? AND status = 'pending'",
                    (args.source,),
                ).fetchall()
                for r in rows:
                    if str(r["dedupe_key"]) not in keep_set:
                        store.conn.execute(
                            """
                            UPDATE decisions
                            SET status = 'resolved_externally',
                                execution_status = 'pruned_stale',
                                execution_note = ?,
                                revision = revision + 1,
                                updated_at = ?
                            WHERE id = ? AND status = 'pending'
                            """,
                            (str(args.reason)[:200], now_iso, int(r["id"])),
                        )
                        pruned.append(int(r["id"]))
            write_unified_brief(store, args.reports_dir)
            print(json.dumps({"source": args.source, "pruned": pruned, "kept": sorted(keep_set)}, ensure_ascii=False, indent=2))
            return 0

        if args.cmd == "radar":
            if args.who.strip():
                res = query_named_vip(store, args.who.strip(), vip_config_path=args.vip_config, swato_json=args.swato_json)
            else:
                res = query_missed_vip(store, vip_config_path=args.vip_config, swato_json=args.swato_json)
            print(json.dumps(res, ensure_ascii=False, indent=2))
            return 0

        if args.cmd == "vip":
            if args.verb == "list":
                print(json.dumps(load_vip_radar_config(args.vip_config), ensure_ascii=False, indent=2))
                return 0
            aliases = [a.strip() for a in args.aliases.split(",") if a.strip()]
            res = add_vip_entry(
                name=args.name,
                aliases=aliases,
                kind=args.kind,
                project=args.project,
                priority=args.priority,
                passive_push=args.passive_push,
                path=args.vip_config,
            )
            print(json.dumps(res, ensure_ascii=False, indent=2))
            return 0

        if args.cmd == "stats":
            print(json.dumps(store.usage_stats(days=args.days), ensure_ascii=False, indent=2))
            return 0

        if args.cmd == "ingest-lifelog":
            raw_text = args.text.strip() or sys.stdin.read().strip()
            notifier = HubNotifier(env_file=args.env_file)
            res = ingest_lifelog_text(store, raw_text, title=args.title, source=args.source, env_file=args.env_file, notifier=notifier)
            print(json.dumps(res, ensure_ascii=False, indent=2))
            return 0

        if args.cmd == "evening-report":
            summary = build_evening_report(store, date_str=args.date or None, reports_dir=args.reports_dir)
            if not args.dry_run and not args.no_notify:
                notifier = HubNotifier(env_file=args.env_file)
                if notifier.active_channels:
                    push_res = notifier.send_notification(summary["glasses_title"], summary["glasses_body"])
                    summary["glasses_notified"] = bool(push_res.get("ok"))
                    summary["push_channels"] = notifier.active_channels
                else:
                    summary["glasses_notified"] = False
                    summary["glasses_skip_reason"] = "no_push_channel_online"
            print(json.dumps(summary, ensure_ascii=False, indent=2))
            return 0

        if args.cmd == "sync":
            meta, items = load_swato_watch_items(args.swato_json)
            llm_base, llm_model, llm_key = _resolve_llm_config(args.env_file)
            items, llm_note = refine_with_lan_llm(items, llm_base, llm_model, api_key=llm_key)
            tiers = ("L2", "L1") if args.include_l1 else ("L2",)
            if args.dry_run:
                out: dict[str, Any] = {
                    "meta": meta,
                    "dry_run": True,
                    "llm_note": llm_note,
                    "tier_breakdown": {t: sum(1 for it in items if it.tier == t) for t in ("L2", "L1", "L0")},
                    "refined_items": [
                        {
                            "tier": it.tier,
                            "project": it.project,
                            "action_type": it.action_type,
                            "target_chat": it.target_chat,
                            "summary": it.summary,
                            "draft_reply": it.draft_reply,
                            "risk": it.risk,
                        }
                        for it in items
                    ],
                }
                if args.write_report:
                    out["report_path"] = _write_sync_report(out, args.write_report, args.reports_dir)
                print(json.dumps(out, ensure_ascii=False, indent=2))
                return 0
            inserted = store.upsert_items(items)
            resolved_chats = meta.get("resolved_chats") or []
            reconciled_ids: list[int] = []
            notifier = HubNotifier(env_file=args.env_file)
            if resolved_chats:
                reconciled_ids = store.reconcile_external_replies(
                    resolved_chats,
                    notifier if notifier.openrayneo_online() else None,
                )
            pending = store.list_pending(limit=args.max_todos, tiers=tiers)
            out = {
                "meta": meta,
                "llm_note": llm_note,
                "newly_queued": len(inserted),
                "reconciled_externally": reconciled_ids,
                "tier_breakdown": {t: sum(1 for it in items if it.tier == t) for t in ("L2", "L1", "L0")},
                "pending_top5": [
                    {
                        "id": r["id"],
                        "tier": r.get("tier"),
                        "project": r["project"],
                        "action_type": r["action_type"],
                        "target_chat": r["target_chat"],
                        "summary": r["summary"],
                        "draft_reply": r["draft_reply"],
                    }
                    for r in pending
                ],
            }
            if notifier.active_channels:
                out["glasses_sync"] = sync_to_glasses(
                    store,
                    notifier,
                    meta,
                    max_todos=args.max_todos,
                    push_notification=not args.no_notify,
                    include_l1=args.include_l1,
                    daily_cap=args.daily_cap,
                    env_file=args.env_file,
                )
                out["glasses_sync"]["channels"] = notifier.active_channels
            else:
                out["glasses_sync"] = {"skipped": "no_push_channel_online"}
            if args.write_report:
                out["report_path"] = _write_sync_report(out, args.write_report, args.reports_dir)
            try:
                out["external_sync"] = sync_external_sources(store, reports_dir=args.reports_dir)
            except Exception as exc:
                out["external_sync_error"] = str(exc)
            print(json.dumps(out, ensure_ascii=False, indent=2))
            return 0

        if args.cmd == "watch":
            try:
                client: OpenRayneoClient | None = OpenRayneoClient(env_file=args.env_file, timeout=3.0)
            except Exception:
                client = None
            notifier = HubNotifier(env_file=args.env_file, openrayneo=client)
            poki_dev = resolve_wechat_sender_device(args.poki_device, args.env_file)
            enable_t3 = args.enable_t3 or (get_config("HUB_ENABLE_T3", "", args.env_file) == "1")
            sync_recs = args.sync_records or (get_config("OPENRAYNEO_RECORDS_SYNC", "", args.env_file) == "1")
            last_todo_poll = 0.0
            last_ext_sync = 0.0

            def _run_background_reconcile_once(bg_store: HubStore, bg_notifier: HubNotifier, bg_client: OpenRayneoClient | None) -> None:
                nonlocal last_ext_sync
                try:
                    rec_res = reconcile_jobs(bg_store, bg_notifier, openrayneo_client=bg_client, env_file=args.env_file)
                    sp = rec_res.get("step2_pushes") or {}
                    if rec_res["updated"] or rec_res["callbacks_sent"] or rec_res["recovered_orphans"] or rec_res["derived_written"] or rec_res["recovered_push_claims"] or sp.get("sent"):
                        print(json.dumps({"reconcile_jobs": rec_res}, ensure_ascii=False), flush=True)
                except Exception as exc:
                    print(json.dumps({"reconcile_error": str(exc)}, ensure_ascii=False), file=sys.stderr, flush=True)
                if sync_recs and bg_client is not None:
                    try:
                        sr = sync_openrayneo_records(bg_store, bg_client, env_file=args.env_file, notifier=bg_notifier)
                        if sr.get("newly_queued"):
                            print(json.dumps({"sync_records": sr}, ensure_ascii=False), flush=True)
                    except Exception as exc:
                        print(json.dumps({"sync_records_error": str(exc)}, ensure_ascii=False), file=sys.stderr, flush=True)
                now_ext = time.monotonic()
                if last_ext_sync == 0.0 or (now_ext - last_ext_sync) >= 900.0:
                    last_ext_sync = now_ext
                    try:
                        ext_res = sync_external_sources(bg_store, reports_dir=args.reports_dir)
                        f_in = (ext_res.get("feishu") or {}).get("inserted", 0)
                        m_in = (ext_res.get("meeting_grok") or {}).get("inserted", 0)
                        f_res = (ext_res.get("feishu") or {}).get("resolved") or []
                        m_res = (ext_res.get("meeting_grok") or {}).get("resolved") or []
                        if f_in or m_in or f_res or m_res:
                            print(json.dumps({"sync_external": ext_res}, ensure_ascii=False), flush=True)
                    except Exception as exc:
                        print(json.dumps({"sync_external_error": str(exc)}, ensure_ascii=False), file=sys.stderr, flush=True)
                if get_config("GROK_BUS_ENABLED", "", args.env_file).strip() == "1":
                    try:
                        from grok_bus import run_grok_bus_tick
                        gb_res = run_grok_bus_tick(bg_store, env_file=args.env_file)
                        fl = gb_res.get("flush") or {}
                        sw = gb_res.get("sweep") or {}
                        if fl.get("sent") or fl.get("failed_fallback") or sw.get("expired"):
                            print(json.dumps({"grok_bus": gb_res}, ensure_ascii=False), flush=True)
                    except Exception as exc:
                        print(json.dumps({"grok_bus_error": str(exc)}, ensure_ascii=False), file=sys.stderr, flush=True)

            stop_bg = threading.Event()
            bg_thread: threading.Thread | None = None
            reader_queue: queue.Queue[tuple[dict[str, Any], int | None] | None] = queue.Queue(maxsize=16)
            reader_thread: threading.Thread | None = None
            exec_queue: queue.Queue[int | None] = queue.Queue(maxsize=32)
            exec_thread: threading.Thread | None = None
            enqueue_rf: Callable[[dict[str, Any], int | None], None] | None = None
            enqueue_exec: Callable[[int], None] | None = None
            if args.once:
                _run_background_reconcile_once(store, notifier, client)
            else:
                # P1-7 fix: run slow reconcile_jobs (up to 20s per T3 CLI call) & sync_records on a dedicated daemon thread
                # with its own SQLite connection so the 0.5s voice/crown loop is NEVER blocked!
                def _bg_worker() -> None:
                    bg_store = HubStore(args.db)
                    try:
                        try:
                            bg_client: OpenRayneoClient | None = OpenRayneoClient(env_file=args.env_file, timeout=3.0)
                        except Exception:
                            bg_client = None
                        bg_notifier = HubNotifier(env_file=args.env_file, openrayneo=bg_client)
                        interval_s = max(10.0, float(args.reconcile_interval))
                        while not stop_bg.is_set():
                            _run_background_reconcile_once(bg_store, bg_notifier, bg_client)
                            stop_bg.wait(timeout=interval_s)
                    finally:
                        bg_store.close()

                def _reader_worker() -> None:
                    rf_store = HubStore(args.db)
                    try:
                        try:
                            rf_client: OpenRayneoClient | None = OpenRayneoClient(env_file=args.env_file, timeout=5.0)
                        except Exception:
                            rf_client = None
                        while not stop_bg.is_set():
                            try:
                                item = reader_queue.get(timeout=0.5)
                            except queue.Empty:
                                continue
                            if item is None:
                                break
                            ev_item, did_item = item
                            if rf_client is not None:
                                try:
                                    _run_voice_read_full(rf_store, rf_client, ev_item, did_item)
                                except Exception as exc:
                                    print(json.dumps({"reader_error": str(exc)}, ensure_ascii=False), file=sys.stderr, flush=True)
                    finally:
                        rf_store.close()

                def _exec_worker() -> None:
                    ex_store = HubStore(args.db)
                    try:
                        try:
                            ex_client: OpenRayneoClient | None = OpenRayneoClient(env_file=args.env_file, timeout=5.0)
                        except Exception:
                            ex_client = None
                        ex_notifier = HubNotifier(env_file=args.env_file, openrayneo=ex_client)
                        while not stop_bg.is_set():
                            target_jid: int | None = None
                            try:
                                item = exec_queue.get(timeout=0.3)
                                if item is None:
                                    break
                                target_jid = int(item)
                            except queue.Empty:
                                target_jid = None
                            try:
                                out = execute_queued_job(
                                    ex_store,
                                    ex_notifier,
                                    ex_client,
                                    job_id=target_jid,
                                    poki_device=poki_dev,
                                    env_file=args.env_file,
                                )
                                if out.get("status") != "empty":
                                    print(json.dumps({"bg_exec": out}, ensure_ascii=False), flush=True)
                            except Exception as exc:
                                print(json.dumps({"bg_exec_error": str(exc)}, ensure_ascii=False), file=sys.stderr, flush=True)
                    finally:
                        ex_store.close()

                def _enqueue_rf(ev_item: dict[str, Any], did_item: int | None) -> None:
                    try:
                        reader_queue.put_nowait((ev_item, did_item))
                    except queue.Full:
                        pass

                def _enqueue_exec(jid: int) -> None:
                    try:
                        exec_queue.put_nowait(int(jid))
                    except queue.Full:
                        pass

                enqueue_rf = _enqueue_rf
                enqueue_exec = _enqueue_exec
                bg_thread = threading.Thread(target=_bg_worker, name="rayneo-reconciler", daemon=True)
                bg_thread.start()
                reader_thread = threading.Thread(target=_reader_worker, name="rayneo-reader", daemon=True)
                reader_thread.start()
                exec_thread = threading.Thread(target=_exec_worker, name="rayneo-executor", daemon=True)
                exec_thread.start()

            try:
                while True:
                    now_m = time.monotonic()
                    online = False
                    if client is not None:
                        online, _ = _glasses_is_online(client)
                    if online and client is not None:
                        # P1-4 fix: sweep expired short-lived CLI HUD sessions so glasses cleanly exit '实时字幕'
                        sweep_expired_hud(store, client)
                        do_todos = args.once or (now_m - last_todo_poll) >= 1.5
                        if do_todos:
                            last_todo_poll = now_m
                        try:
                            res = poll_once(
                                store,
                                client,
                                args.outbox,
                                poki_device=poki_dev,
                                enable_t3=enable_t3,
                                check_todos=do_todos,
                                enqueue_read_full=enqueue_rf,
                                enqueue_execution=enqueue_exec,
                                env_file=args.env_file,
                            )
                            if args.once or res["approved"] or res["dismissed"] or res["voice_handled"]:
                                print(json.dumps(res, ensure_ascii=False, indent=2), flush=True)
                        except Exception as exc:
                            print(json.dumps({"poll_error": str(exc)}, ensure_ascii=False), file=sys.stderr, flush=True)

                    if args.once:
                        return 0
                    time.sleep(max(0.3, args.interval) if online else 5.0)
            finally:
                stop_bg.set()
                try:
                    reader_queue.put_nowait(None)
                except queue.Full:
                    pass
                try:
                    exec_queue.put_nowait(None)
                except queue.Full:
                    pass
                if bg_thread is not None:
                    bg_thread.join(timeout=2.0)
                if reader_thread is not None:
                    reader_thread.join(timeout=2.0)
                if exec_thread is not None:
                    exec_thread.join(timeout=2.0)
        return 0
    finally:
        store.close()


if __name__ == "__main__":
    sys.exit(main())
