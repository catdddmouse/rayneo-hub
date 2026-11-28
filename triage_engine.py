"""Ingest local WeChat digests & phone LifeLog transcripts and triage via Cloud/LAN OpenAI API.

Implements the L0 / L1 / L2 three-tier anti-fatigue funnel:
  - L0 (silent archive): already replied by us / chatter / non-urgent -> never pushed to glasses
  - L1 (scheduled batch): normal quotes / supplier updates / meeting candidates -> batch review
  - L2 (urgent interrupt): money/refund/500 outage >15m / explicit urgent client -> pushed immediately
All non-WeChat actionable work (coding + supplier/ops follow-up) unifies into `t3_task` with human approval.
"""
from __future__ import annotations

import hashlib
import ipaddress
import json
import re
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from hub_config import get_digest_latest_path, get_valid_projects, guess_project_id, load_hub_config


def open_llm_url(req: urllib.request.Request, timeout: float = 90.0):
    """Bypass macOS HTTP proxy ONLY for private LAN/loopback hosts; keep proxy for public cloud APIs."""
    host = (urllib.parse.urlsplit(req.full_url).hostname or "").lower()
    bypass = host in {"localhost", "127.0.0.1", "::1"}
    if not bypass and host:
        try:
            ip = ipaddress.ip_address(host)
            bypass = ip.is_private or ip.is_loopback
        except ValueError:
            bypass = host.endswith(".local")
    if bypass:
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        return opener.open(req, timeout=timeout)
    return urllib.request.urlopen(req, timeout=timeout)


DEFAULT_SWATO_LATEST = get_digest_latest_path()

L2_KEYWORDS = ("500", "502", "503", "504", "报错", "挂了", "用不了", "断了", "退款", "充值", "扣费", "异常", "急", "紧急")
VALID_ACTION_TYPES = {"wechat_reply", "t3_task", "review_only"}
VALID_PROJECTS = get_valid_projects()


def normalize_action_type(raw: str) -> str:
    val = str(raw or "").strip().lower()
    if val == "cindy_task":
        # Legacy alias unified into T3 (zero dead-letter JSONL queues)
        return "t3_task"
    return val if val in VALID_ACTION_TYPES else "review_only"


@dataclass
class DecisionItem:
    dedupe_key: str
    source: str                 # swato_client | swato_supplier | lifelog_share | lifelog_openrayneo | glasses_voice | manual
    project: str                # Configured project id from projects.json | general
    action_type: str            # wechat_reply | t3_task | review_only
    target_chat: str            # Exact WeChat chat/group display name or source label
    summary: str                # Ultra-short summary for glasses (<= 36 chars)
    draft_reply: str = ""       # Proposed reply or task brief
    priority: int = 2           # 1=P0 urgent, 2=P1 normal, 3=P2 info
    tier: str = "L1"            # L0 | L1 | L2 (only L2 interrupts immediately)
    risk: str = "high"          # low | high
    reasons: list[str] = field(default_factory=list)
    last_time: str = ""
    context_snippets: list[str] = field(default_factory=list)
    source_ref: dict[str, Any] = field(default_factory=dict)

    def glasses_todo_title(self, code: int) -> str:
        prefix = "发" if self.action_type == "wechat_reply" else ("T3" if self.action_type == "t3_task" else "看")
        raw = f"#{code} {prefix}:{self.target_chat or self.project} {self.summary}"
        return raw[:44]


def _make_dedupe_key(source: str, chat: str, last_time: str) -> str:
    payload = f"{source}|{chat}|{last_time}".encode("utf-8")
    return hashlib.sha1(payload).hexdigest()[:16]


def _guess_project(chat_name: str, text: str) -> str:
    return guess_project_id(chat_name, text)


def _classify_tier(source: str, row: dict[str, Any], blob: str) -> str:
    if row.get("last_by_us") is True:
        return "L0"
    mins_ago = int(row.get("mins_ago") or 0)
    has_l2_kw = any(kw in blob for kw in L2_KEYWORDS)
    if source == "swato_client" and (has_l2_kw or mins_ago >= 15 or int(row.get("unread") or 0) >= 5):
        return "L2"
    if source == "swato_supplier" and has_l2_kw:
        return "L2"
    return "L1"


def load_swato_watch_items(
    latest_path: Path = DEFAULT_SWATO_LATEST,
    max_clients: int = 4,
    max_suppliers: int = 4,
) -> tuple[dict[str, Any], list[DecisionItem]]:
    """Read ~/Documents/wechat-digests/swato-watch/latest.json without touching raw WeChat DBs."""
    if not latest_path.exists():
        return {"exists": False, "path": str(latest_path)}, []
    data = json.loads(latest_path.read_text(encoding="utf-8"))
    meta = {
        "exists": True,
        "generated_at": data.get("generated_at", ""),
        "watched_total": data.get("watched_total", 0),
        "active_total": data.get("active_total", 0),
        "urgent_client_count": data.get("urgent_client_count", 0),
        "urgent_supplier_count": data.get("urgent_supplier_count", 0),
        "normal_count": data.get("normal_count", 0),
    }
    items: list[DecisionItem] = []

    def build_items(rows: list[dict[str, Any]], source: str, priority: int, limit: int) -> None:
        for row in rows[:limit]:
            chat = (row.get("display") or row.get("remark") or row.get("nick") or "未知会话").strip()
            last_time = str(row.get("last_time") or "")
            reasons = [str(r) for r in (row.get("reasons") or [])]
            snippets = row.get("snippets") or []
            ctx_lines: list[str] = []
            for s in snippets[-4:]:
                sender = str(s.get("sender") or "")
                txt = str(s.get("text") or "").replace("\n", " ").strip()[:100]
                if txt:
                    ctx_lines.append(f"{sender}: {txt}" if sender else txt)
            last_text = str(snippets[-1].get("text") or "").replace("\n", " ").strip() if snippets else ""
            short_reason = reasons[0] if reasons else f"未读{row.get('unread', 0)}条"
            summary = (last_text[:28] if last_text else short_reason)[:36]
            blob = f"{chat} {' '.join(reasons)} {' '.join(ctx_lines)}"
            project = _guess_project(chat, blob)
            tier = _classify_tier(source, row, blob)
            # Unified: client -> wechat_reply, supplier follow-up -> t3_task (no dead-letter cindy_task)
            action_type = "wechat_reply" if source == "swato_client" else "t3_task"
            draft = (
                "收到，这边正在核查并处理，稍后同步进展。"
                if source == "swato_client"
                else f"核查供应商「{chat}」最新动态（{short_reason}），整理风险点与处理建议供拍板。"
            )
            items.append(
                DecisionItem(
                    dedupe_key=_make_dedupe_key(source, chat, last_time),
                    source=source,
                    project=project,
                    action_type=action_type,
                    target_chat=chat,
                    summary=summary,
                    draft_reply=draft,
                    priority=priority,
                    tier=tier,
                    risk="high",
                    reasons=reasons,
                    last_time=last_time,
                    context_snippets=ctx_lines,
                )
            )

    build_items(data.get("urgent_clients") or [], "swato_client", priority=1, limit=max_clients)
    build_items(data.get("urgent_suppliers") or [], "swato_supplier", priority=2, limit=max_suppliers)
    resolved_chats = sorted(
        {
            str(r.get("display") or r.get("remark") or r.get("nick") or "").strip()
            for r in (data.get("normal_updates") or [])
            if r.get("last_by_us") is True
        }
        - {""}
    )
    meta["resolved_chats"] = resolved_chats
    return meta, items


def _call_chat_json(
    api_base: str,
    model: str,
    api_key: str,
    system_prompt: str,
    user_content: str,
    timeout: float = 90.0,
) -> tuple[Any, str | None]:
    endpoint = api_base.rstrip("/") + "/chat/completions"
    payload: dict[str, Any] = {
        "model": model,
        "temperature": 0.1,
        "messages": [
            {"role": "system", "content": system_prompt},
            {"role": "user", "content": user_content},
        ],
    }
    if "qwen3" in model.lower() and ("192.168." in api_base or "127.0.0.1" in api_base or ":11434" in api_base):
        payload["reasoning_effort"] = "none"
    req = urllib.request.Request(
        endpoint,
        data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
        headers={
            "Content-Type": "application/json",
            "Authorization": f"Bearer {api_key}",
        },
        method="POST",
    )
    try:
        with open_llm_url(req, timeout=timeout) as resp:
            body = json.loads(resp.read().decode("utf-8"))
        content = body["choices"][0]["message"]["content"].strip()
        if "</think>" in content:
            content = content.split("</think>", 1)[1].strip()
        if content.startswith("```"):
            content = "\n".join(line for line in content.splitlines() if not line.strip().startswith("```")).strip()
        return json.loads(content), None
    except (urllib.error.URLError, TimeoutError, ValueError, KeyError, json.JSONDecodeError) as exc:
        return None, f"llm_fallback:{type(exc).__name__}"


def refine_with_lan_llm(
    items: list[DecisionItem],
    api_base: str,
    model: str,
    api_key: str = "ollama",
    timeout: float = 90.0,
) -> tuple[list[DecisionItem], str | None]:
    """Use Cloud/LAN OpenAI-compatible API to classify L0/L1/L2, summarize & draft replies."""
    if not items or not api_base:
        return items, "skipped_no_llm_configured"
    compact_input = [
        {
            "idx": i,
            "source": it.source,
            "chat": it.target_chat,
            "reasons": it.reasons[:3],
            "snippets": it.context_snippets[-4:] or [it.summary],
            "default_project": it.project,
            "default_tier": it.tier,
        }
        for i, it in enumerate(items)
    ]
    valid_proj_str = "|".join(sorted(get_valid_projects()))
    system_prompt = (
        "你是老板的智能眼镜信息降噪助手。只输出一个严格合法的 JSON 数组，不要任何解释文字或 markdown。\n"
        "严格遵循视角与事实：\n"
        "- 只能基于 snippets 里的真实对话内容总结，禁止臆造邮件/故障等未出现的词。\n"
        "- source=swato_client 表示客户发了消息、我方尚未回复；action_type 选 wechat_reply 或 review_only，draft_reply 必须是我方发给客户的礼貌回复。\n"
        "- source=swato_supplier 表示上游供应商发来通知或报价；action_type 选 t3_task 或 review_only，draft_reply 是给 T3 团队的核查指令。\n"
        "分级标准：\n"
        "- L0: 闲聊/已处理/无需老板关注\n"
        "- L1: 常规询价/报价/供应商动态/非阻塞事务（午晚批处理）\n"
        "- L2: 仅当涉及资金退款异常、线上报错用不了、或重要客户等待超15分钟需老板立刻拍板\n"
        "每个元素必须包含字段：idx(整数), tier(L0|L1|L2), summary(<=16字直白核心诉求), "
        "action_type(wechat_reply|t3_task|review_only), "
        f"project({valid_proj_str}), "
        "draft_reply(<=60字得体中文拟回复或派单指令), risk(low|high)。"
    )
    parsed, err = _call_chat_json(
        api_base, model, api_key, system_prompt, json.dumps(compact_input, ensure_ascii=False), timeout=timeout
    )
    if err or not isinstance(parsed, list):
        return items, err or "llm_non_list_fallback"

    by_idx = {int(row["idx"]): row for row in parsed if isinstance(row, dict) and "idx" in row}
    for i, it in enumerate(items):
        row = by_idx.get(i)
        if not row:
            continue
        if row.get("tier") in {"L0", "L1", "L2"}:
            it.tier = str(row["tier"])
        if row.get("summary"):
            it.summary = str(row["summary"]).strip()[:36]
        if row.get("draft_reply"):
            it.draft_reply = str(row["draft_reply"]).strip()[:180]
        if row.get("action_type"):
            proposed = normalize_action_type(str(row["action_type"]))
            # Guard: non-client sources may never be escalated into wechat_reply by LLM output
            if proposed == "wechat_reply" and it.source != "swato_client":
                proposed = "review_only"
            it.action_type = proposed
        if row.get("project") in get_valid_projects():
            it.project = str(row["project"])
        if row.get("risk") in {"low", "high"}:
            it.risk = str(row["risk"])
    return items, None


def _candidate_fingerprint(text: str) -> str:
    """Order-independent stable candidate identity so reordering/inserting/deleting bullets never shifts keys."""
    norm = re.sub(r"[\s\W_]+", "", (text or "").lower())
    if not norm:
        norm = (text or "").strip().lower()
    return hashlib.sha1(norm[:80].encode("utf-8")).hexdigest()[:12]


def _fallback_parse_lifelog(raw_text: str, title: str, source: str, source_ref: dict[str, Any]) -> list[DecisionItem]:
    """Deterministic bullet/line splitter when LLM is unavailable; always produces candidate items only."""
    lines = [
        re.sub(r"^[\-\*•\d\.\)\s]+", "", ln).strip()
        for ln in raw_text.splitlines()
        if ln.strip() and len(ln.strip()) >= 4
    ]
    if not lines and raw_text.strip():
        lines = [raw_text.strip()]
    items: list[DecisionItem] = []
    seen_fps: set[str] = set()
    for line in lines[:5]:
        project = _guess_project(title, line)
        is_urgent = any(k in line for k in L2_KEYWORDS)
        has_work_verb = any(k in line for k in ("排查", "修复", "核查", "开发", "上线", "优化", "对接", "整理", "分析", "写", "做", "查一下"))
        action_type = "t3_task" if (project != "general" or has_work_verb) else "review_only"
        fp = _candidate_fingerprint(f"{project}|{action_type}|{line}")
        if fp in seen_fps:
            continue
        seen_fps.add(fp)
        # Blocker #7: order-independent stable candidate key (NO array index, NO source_revision!)
        if source_ref.get("record_id"):
            ref_seed = f"rec:{source_ref['record_id']}:fp:{fp}"
        else:
            ref_seed = f"share:{title}:fp:{fp}"
        dedupe_key = "ll-" + hashlib.sha1(ref_seed.encode("utf-8")).hexdigest()[:14]
        items.append(
            DecisionItem(
                dedupe_key=dedupe_key,
                source=source,
                project=project,
                action_type=action_type,
                target_chat=(title or "全天智记")[:24],
                summary=line[:36],
                draft_reply=f"【来自{title or '全天智记'}】{line[:160]}",
                priority=1 if is_urgent else 2,
                tier="L2" if is_urgent else "L1",
                risk="low",
                source_ref=dict(source_ref),
            )
        )
    return items


def ingest_lifelog_to_items(
    raw_text: str,
    *,
    title: str = "全天智记",
    source: str = "lifelog_share",
    source_ref: dict[str, Any] | None = None,
    api_base: str = "",
    model: str = "",
    api_key: str = "",
    timeout: float = 45.0,
) -> tuple[list[DecisionItem], str | None]:
    """Extract structured candidate DecisionItems from phone lifelog / OpenRayneo call or meeting transcripts.

    All returned items are CANDIDATES (pending human confirmation) — never auto-dispatched!
    """
    cleaned = (raw_text or "").strip()
    if not cleaned:
        return [], "empty_text"
    ref = dict(source_ref or {})
    if not api_base or not model:
        return _fallback_parse_lifelog(cleaned, title, source, ref), "rules_fallback"

    cfg = load_hub_config()
    proj_desc = ", ".join(f"{p['id']}({p['display_name']})" for p in cfg.get("projects", []))
    proj_desc = f"{proj_desc}, general(未明确)" if proj_desc else "general(未明确)"
    valid_proj_str = "|".join(sorted(get_valid_projects()))
    system_prompt = (
        "你是老板的电话/会议全天智记分诊助手。请从下面的通话/会议纪要中提取真正需要行动的待办事项（最多5条）。\n"
        "只输出严格合法的 JSON 数组，不要任何解释或 markdown。\n"
        "如果里面没有明确待办，返回空数组 []。\n"
        f"可用项目：{proj_desc}。\n"
        "action_type 只能选：t3_task（需要研发/排查/调研/方案/供应商核查，统一交 T3 执行）或 review_only（纯线下人情/私人提醒，人工查看即可）。\n"
        "绝不选 wechat_reply（严禁从录音自动发微信）。\n"
        "每条包含：tier(L1|L2), summary(<=18字核心待办), action_type(t3_task|review_only), "
        f"project({valid_proj_str}), "
        "instruction(<=100字明确可执行任务描述，附原文关键上下文), risk(low|high)。"
    )
    user_payload = json.dumps({"title": title[:60], "text": cleaned[:3500]}, ensure_ascii=False)
    parsed, err = _call_chat_json(api_base, model, api_key or "ollama", system_prompt, user_payload, timeout=timeout)
    if err or not isinstance(parsed, list):
        return _fallback_parse_lifelog(cleaned, title, source, ref), err or "llm_non_list_fallback"

    out: list[DecisionItem] = []
    seen_fps: set[str] = set()
    for row in parsed[:5]:
        if not isinstance(row, dict):
            continue
        summary = str(row.get("summary") or "").strip()[:36]
        instruction = str(row.get("instruction") or summary).strip()[:180]
        if not summary:
            continue
        action_type = normalize_action_type(str(row.get("action_type") or "review_only"))
        if action_type == "wechat_reply":
            action_type = "review_only"
        project = str(row.get("project") or "general").strip().lower()
        if project not in get_valid_projects():
            project = _guess_project(title, f"{summary} {instruction}")
        tier = "L2" if row.get("tier") == "L2" else "L1"
        risk = "high" if row.get("risk") == "high" else "low"
        # Round-3 fix: use stable source task ID if present, else combine project + action + summary + instruction
        # so two distinct projects/tasks sharing the same short summary are NEVER silently collapsed!
        stable_id = str(row.get("task_id") or row.get("id") or "").strip()
        if stable_id:
            fp = _candidate_fingerprint(f"id:{stable_id}")
        else:
            fp = _candidate_fingerprint(f"{project}|{action_type}|{summary}|{instruction}")
        if fp in seen_fps:
            continue
        seen_fps.add(fp)
        # Blocker #7: order-independent stable candidate key (NO array index, NO source_revision!)
        if ref.get("record_id"):
            ref_seed = f"rec:{ref['record_id']}:fp:{fp}"
        else:
            ref_seed = f"share:{title}:fp:{fp}"
        dedupe_key = "ll-" + hashlib.sha1(ref_seed.encode("utf-8")).hexdigest()[:14]
        out.append(
            DecisionItem(
                dedupe_key=dedupe_key,
                source=source,
                project=project,
                action_type=action_type,
                target_chat=(title or "全天智记")[:24],
                summary=summary,
                draft_reply=instruction,
                priority=1 if tier == "L2" else 2,
                tier=tier,
                risk=risk,
                source_ref=dict(ref),
            )
        )
    return out, None
