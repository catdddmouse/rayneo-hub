"""Voice target normalization, alias mapping, and LAN 4090 homophone resolution.

Solves real-world Mandarin/English ASR pitfalls on smart glasses:
  1. Homophones: "张山" -> "张三", "文件助手" -> "文件传输助手"
  2. Mixed EN/CN numerals: "PROJ eleven" / "普罗杰十一" / "PROJ 11" -> "PROJ11..."
  3. Zero-padding: "PROJ 1" -> "PROJ01-Gateway-商务"
  4. Strict grounding: LAN 4090 qwen3:14b may ONLY select from real known WeChat chats.
"""
from __future__ import annotations

import difflib
import json
import re
import sqlite3
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

from hub_config import get_asr_code_prefixes, get_digest_latest_path
from poki_wechat_sender import DEFAULT_ALLOWLIST_FILE, load_allowlist
from triage_engine import DEFAULT_SWATO_LATEST, open_llm_url

DEFAULT_ALIASES_FILE = Path.home() / ".config" / "rayneo-hub" / "contact-aliases.json"
DEFAULT_VAULT_CONTACT_DB = (
    Path.home() / "Library" / "Application Support" / "wechat-local-vault" / "decrypted" / "current" / "contact" / "contact.db"
)

_EN_UNITS = {
    "zero": 0, "oh": 0, "one": 1, "two": 2, "three": 3, "four": 4, "five": 5,
    "six": 6, "seven": 7, "eight": 8, "nine": 9, "ten": 10, "eleven": 11,
    "twelve": 12, "thirteen": 13, "fourteen": 14, "fifteen": 15, "sixteen": 16,
    "seventeen": 17, "eighteen": 18, "nineteen": 19,
}
_EN_TENS = {
    "twenty": 20, "thirty": 30, "forty": 40, "fifty": 50,
    "sixty": 60, "seventy": 70, "eighty": 80, "ninety": 90,
}
_CN_DIGITS = {"零": 0, "〇": 0, "一": 1, "幺": 1, "二": 2, "两": 2, "三": 3, "四": 4, "五": 5, "六": 6, "七": 7, "八": 8, "九": 9}


def _cn_num_to_str(token: str) -> str:
    if not token:
        return token
    # Pure digit sequence like "零一" -> "01", "七二" -> "72"
    if "十" not in token:
        return "".join(str(_CN_DIGITS[ch]) for ch in token if ch in _CN_DIGITS)
    parts = token.split("十", 1)
    tens = _CN_DIGITS.get(parts[0], 1) if parts[0] else 1
    ones = _CN_DIGITS.get(parts[1], 0) if parts[1] else 0
    return str(tens * 10 + ones)


def normalize_spoken_target(
    raw: str,
    *,
    code_prefixes: list[dict[str, Any]] | None = None,
) -> str:
    """Normalize ASR spoken English/Chinese numerals ONLY for alphanumeric code prefixes (never mangling Chinese names).

    Regression fix: previously converted Chinese numerals globally everywhere, corrupting ordinary
    names like '张三' -> '张3' or '一帆' -> '1帆'. Now Chinese numerals are converted ONLY when
    immediately following an ASCII code prefix (e.g. 'SWA十一' -> 'SWA11', 'PROJ零一' -> 'PROJ01').
    """
    s = raw.strip()
    if not s:
        return ""

    # 1. English compound numbers ("twenty one" -> "21") then single words ("eleven" -> "11")
    def _rep_en_compound(m: re.Match) -> str:
        t = _EN_TENS[m.group(1).lower()]
        u = _EN_UNITS[m.group(2).lower()]
        return str(t + u)

    tens_pat = "|".join(_EN_TENS.keys())
    units_1_9 = "one|two|three|four|five|six|seven|eight|nine"
    s = re.sub(rf"\b({tens_pat})[\s-]+({units_1_9})\b", _rep_en_compound, s, flags=re.IGNORECASE)

    all_en = dict(_EN_UNITS)
    all_en.update(_EN_TENS)
    en_pat = "|".join(sorted(all_en.keys(), key=len, reverse=True))
    s = re.sub(rf"\b({en_pat})\b", lambda m: str(all_en[m.group(1).lower()]), s, flags=re.IGNORECASE)

    # 2. Normalize configured code-prefix homophones (e.g. from ~/.config/rayneo-hub/projects.json)
    prefixes = code_prefixes if code_prefixes is not None else get_asr_code_prefixes()
    for entry in prefixes:
        canon = str(entry.get("canonical") or "").strip().upper()
        homos = [str(h).strip() for h in (entry.get("homophones") or []) if str(h).strip()]
        if canon and homos:
            pat = "|".join(homos)
            s = re.sub(rf"(?i)(?:{pat})[\s\-_]*", canon, s)

    # 3. Convert Chinese numerals ONLY when directly attached to an ASCII code prefix (e.g. "PROJ十一" -> "PROJ11", "PROJ 七十二" -> "PROJ72")
    # Never convert standalone Chinese numerals inside ordinary person names ('张三', '一帆', '小五', '周二')!
    s = re.sub(
        r"\b([A-Za-z]{2,})[\s\-_]*([零〇一幺二两三四五六七八九十]+)\b",
        lambda m: f"{m.group(1).upper()}{_cn_num_to_str(m.group(2))}",
        s,
    )

    # 4. Collapse whitespace between ASCII code prefix and digits ("PROJ 11" -> "PROJ11", "proj 23" -> "PROJ23")
    s = re.sub(
        r"\b([A-Za-z]{2,})[\s\-_]+(\d+)\b",
        lambda m: f"{m.group(1).upper()}{m.group(2)}",
        s,
    )
    return re.sub(r"\s+", " ", s).strip()


def load_contact_aliases(path: Path = DEFAULT_ALIASES_FILE) -> dict[str, list[str]]:
    if not path.exists():
        return {}
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        if isinstance(data, dict):
            return {
                str(k).strip(): [str(a).strip() for a in (v if isinstance(v, list) else [v]) if str(a).strip()]
                for k, v in data.items()
                if str(k).strip()
            }
    except (OSError, json.JSONDecodeError):
        pass
    return {}


def load_known_chats(
    *,
    allowlist_path: Path = DEFAULT_ALLOWLIST_FILE,
    aliases_path: Path = DEFAULT_ALIASES_FILE,
    swato_path: Path = DEFAULT_SWATO_LATEST,
    vault_contact_db: Path = DEFAULT_VAULT_CONTACT_DB,
    max_vault_contacts: int = 250,
) -> list[str]:
    """Collect real WeChat chat display names in priority order (allowlist -> aliases -> Swato -> local vault)."""
    ordered: list[str] = []
    seen: set[str] = set()

    def add(name: str) -> None:
        cleaned = name.strip()
        if cleaned and cleaned not in seen:
            seen.add(cleaned)
            ordered.append(cleaned)

    for name in sorted(load_allowlist(allowlist_path)):
        add(name)
    for canonical in load_contact_aliases(aliases_path):
        add(canonical)
    if swato_path.exists():
        try:
            data = json.loads(swato_path.read_text(encoding="utf-8"))
            for key in ("urgent_clients", "urgent_suppliers", "normal_updates"):
                for row in data.get(key) or []:
                    add(str(row.get("display") or row.get("remark") or row.get("nick") or ""))
        except (OSError, json.JSONDecodeError):
            pass
    if vault_contact_db.exists():
        try:
            conn = sqlite3.connect(f"file:{vault_contact_db}?mode=ro", uri=True)
            rows = conn.execute(
                "SELECT remark, nick_name FROM contact WHERE username NOT LIKE 'gh_%' "
                "AND (remark != '' OR username LIKE '%@chatroom') LIMIT ?",
                (max_vault_contacts,),
            ).fetchall()
            conn.close()
            for rem, nick in rows:
                add(str(rem or nick or ""))
        except sqlite3.Error:
            pass
    return ordered


def _swa_code_candidates(norm: str) -> list[str]:
    """For 'SWA1' return ['swa1', 'swa01']; for 'PROJ11' return ['proj11']."""
    m = re.match(r"(?i)^([a-z]{2,})(\d+)$", norm)
    if not m:
        return []
    prefix = m.group(1).lower()
    num = int(m.group(2))
    codes = {f"{prefix}{num}", f"{prefix}{num:02d}"}
    return sorted(codes, key=len, reverse=True)


def _resolve_with_lan_llm(
    spoken_target: str,
    normalized_target: str,
    candidates: list[str],
    api_base: str,
    model: str,
    api_key: str = "ollama",
    timeout: float = 6.0,
) -> dict[str, Any] | None:
    if not api_base or not candidates:
        return None
    endpoint = api_base.rstrip("/") + "/chat/completions"
    system_prompt = (
        "你是微信语音指令的联系人/群聊纠错器。用户通过智能眼镜说话，ASR 可能出现中文同音错字（如 张三->张山）或简称。\n"
        "你只能从给定的 candidates 列表里挑选最可能匹配的真实会话名，绝对禁止编造列表以外的名字。\n"
        "只输出严格合法的 JSON 对象，不要解释文字：\n"
        "{\"matched\": \"候选列表中的精确原字符串或null\", \"confidence\": 0到1小数, \"alternatives\": [\"其他可能候选\"], \"reason\": \"简短原因\"}"
    )
    payload: dict[str, Any] = {
        "model": model,
        "temperature": 0.0,
        "messages": [
            {"role": "system", "content": system_prompt},
            {
                "role": "user",
                "content": json.dumps(
                    {
                        "spoken_target": spoken_target,
                        "normalized_target": normalized_target,
                        "candidates": candidates[:80],
                    },
                    ensure_ascii=False,
                ),
            },
        ],
    }
    if "qwen3" in model.lower() and ("192.168." in api_base or "127.0.0.1" in api_base or ":11434" in api_base):
        payload["reasoning_effort"] = "none"
    req = urllib.request.Request(
        endpoint,
        data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
        headers={"Content-Type": "application/json", "Authorization": f"Bearer {api_key or 'ollama'}"},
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
        parsed = json.loads(content)
        if not isinstance(parsed, dict):
            return None
        matched = parsed.get("matched")
        cand_set = set(candidates)
        if matched is not None and matched not in cand_set:
            return None
        alts = [a for a in (parsed.get("alternatives") or []) if a in cand_set and a != matched]
        return {
            "matched": matched,
            "confidence": float(parsed.get("confidence") or 0.0),
            "alternatives": alts[:3],
            "method": "lan_4090_llm",
            "reason": str(parsed.get("reason") or ""),
        }
    except (urllib.error.URLError, TimeoutError, ValueError, KeyError, json.JSONDecodeError):
        return None


def resolve_chat_target(
    spoken_target: str,
    *,
    candidates: list[str] | None = None,
    aliases: dict[str, list[str]] | None = None,
    llm_base: str = "",
    llm_model: str = "qwen3:14b",
    llm_key: str = "ollama",
) -> dict[str, Any]:
    """Resolve spoken target name -> exact real WeChat chat display name (3-layer grounded funnel)."""
    raw = spoken_target.strip()
    norm = normalize_spoken_target(raw)
    cands = candidates if candidates is not None else load_known_chats()
    alias_map = aliases if aliases is not None else load_contact_aliases()

    if not raw:
        return {"matched": None, "normalized": norm, "confidence": 0.0, "alternatives": [], "method": "empty"}

    # Layer 1a: Exact match (case-insensitive)
    lower_map = {c.lower(): c for c in cands}
    for probe in (raw.lower(), norm.lower()):
        if probe in lower_map:
            return {"matched": lower_map[probe], "normalized": norm, "confidence": 1.0, "alternatives": [], "method": "exact"}

    # Layer 1b: Explicit personal alias / homophone dictionary
    for canonical, alias_list in alias_map.items():
        norm_aliases = {a.lower() for a in alias_list} | {normalize_spoken_target(a).lower() for a in alias_list}
        if raw.lower() in norm_aliases or norm.lower() in norm_aliases:
            return {"matched": canonical, "normalized": norm, "confidence": 0.98, "alternatives": [], "method": "alias"}

    # Layer 2a: Normalized alphanumeric code prefix match (handles "PROJ eleven" -> "PROJ11-*", "PROJ 1" -> "PROJ01-*")
    swa_codes = _swa_code_candidates(norm)
    if swa_codes:
        hits: list[str] = []
        for c in cands:
            c_compact = re.sub(r"[\s\-_]+", "", c).lower()
            for code in swa_codes:
                if re.match(rf"^{re.escape(code)}(?:\D|$)", c_compact):
                    if c not in hits:
                        hits.append(c)
        if hits:
            return {
                "matched": hits[0],
                "normalized": norm,
                "confidence": 0.95 if len(hits) == 1 else 0.75,
                "alternatives": hits[1:4],
                "method": "swa_code_prefix",
            }

    # Layer 2b: Substring match on normalized token (len >= 2)
    if len(norm) >= 2:
        sub_hits = [c for c in cands if norm.lower() in c.lower()]
        if len(sub_hits) == 1:
            return {"matched": sub_hits[0], "normalized": norm, "confidence": 0.90, "alternatives": [], "method": "substring"}
        if len(sub_hits) > 1:
            return {"matched": sub_hits[0], "normalized": norm, "confidence": 0.70, "alternatives": sub_hits[1:4], "method": "substring_multi"}

    # Layer 3: LLM homophone & fuzzy semantic resolution (cloud or LAN 4090, strictly grounded in candidates)
    llm_res = _resolve_with_lan_llm(raw, norm, cands, llm_base, llm_model, api_key=llm_key)
    if llm_res and llm_res.get("matched") and llm_res.get("confidence", 0.0) >= 0.55:
        llm_res["normalized"] = norm
        return llm_res

    # Final lightweight fallback: difflib closest string
    close = difflib.get_close_matches(norm, cands, n=3, cutoff=0.6)
    if close:
        return {"matched": close[0], "normalized": norm, "confidence": 0.65, "alternatives": close[1:], "method": "difflib"}

    return {"matched": None, "normalized": norm, "confidence": 0.0, "alternatives": [], "method": "unmatched"}


# Strict safety allowlist: LLM NLU may ONLY draft/preview/query/cancel; it is HARD-FORBIDDEN from ever returning confirm/approve!
LLM_ALLOWED_VOICE_INTENTS = frozenset({
    "compose_wechat",
    "create_t3_task",
    "summary",
    "next_item",
    "read_full",
    "exit_dialog",
    "dismiss",
    "cancel_focused",
    "ping",
    "unknown",
})

_STRONG_NEGATION_BLOCK_RE = re.compile(
    r"^(?:(?:小雷|你好|嗨|喂|帮我|请)[，,。\s!！]*)*(?:不要|别|不用|不必|先别|暂不)\s*(?:给|向|跟|派|开|发|确认|同意)",
    flags=re.IGNORECASE,
)

_CANCEL_CUE_RE = re.compile(r"(?:取消|跳过|不发|别发|不要|算了|忽略|撤回|删掉|删除|停)")


def resolve_voice_intent_with_llm(
    raw_text: str,
    *,
    llm_base: str,
    llm_model: str = "qwen-flash",
    llm_key: str = "",
    timeout: float = 4.0,
) -> dict[str, Any] | None:
    """Safe natural-language voice intent router backed by qwen-flash (draft/query/cancel ONLY — NEVER confirm/send!)."""
    text = (raw_text or "").strip()
    if not text or not llm_base or len(text) < 2:
        return None
    # Hard safety floor: never ask LLM to draft/dispatch on explicit leading negations like '不要给小王说周五见'
    if _STRONG_NEGATION_BLOCK_RE.search(text):
        return None

    endpoint = llm_base.rstrip("/") + "/chat/completions"
    system_prompt = (
        "你是 RayNeo 智能眼镜中文语音助手的意图路由器。用户自然口语说话（可能有口吃、省略、倒装或口语填充词）。\n"
        "你只能返回严格合法的单行 JSON 对象，绝不输出解释文字。\n"
        "允许的 intent 仅限：\n"
        "- compose_wechat: 用户明确想给某人/某群发微信（仅建预览草稿，不会直接发）。必填 target_spoken(<=24字) 和 message(<=300字，请自动去掉‘说一声/说一下/讲一声’这类口语过渡词，只留实际要发的正文)。\n"
        "- create_t3_task: 用户想查代码/项目进度/提交记录/排查问题/写代码/派任务给AI。必填 instruction(完整任务要求)。\n"
        "- summary: 询问待办/待拍板清单或汇总。\n"
        "- next_item: 看下一条待办。\n"
        "- read_full: 展开看长文/全文/滚屏查看（可选整数 id）。\n"
        "- dismiss: 明确取消/跳过某个编号事项（必填正整数 id）。\n"
        "- cancel_focused: 明确取消/跳过当前事项（无编号）。\n"
        "- exit_dialog: 退出/结束对话/没事了。\n"
        "- ping: 呼叫确认在线（在吗/测试）。\n"
        "- unknown: 闲聊、不完整、否定不要发给某人、或无法确定意图。\n"
        "严禁输出 confirm/approve/confirm_send/发送确认 等任何执行确认类意图；遇到'确认发送7？'这类问句或'不要给某人发...'一律返回 {\"intent\":\"unknown\"}。\n"
        "输出格式示例：\n"
        "{\"intent\":\"compose_wechat\",\"target_spoken\":\"文件传输助手\",\"message\":\"测试封板\"}\n"
        "{\"intent\":\"create_t3_task\",\"instruction\":\"查看后端项目最新提交记录\"}\n"
        "{\"intent\":\"dismiss\",\"id\":7}\n"
        "{\"intent\":\"unknown\"}"
    )
    payload: dict[str, Any] = {
        "model": llm_model,
        "temperature": 0.0,
        "max_tokens": 180,
        "messages": [
            {"role": "system", "content": system_prompt},
            {"role": "user", "content": text[:300]},
        ],
    }
    if "dashscope.aliyuncs.com" in llm_base.lower():
        payload["enable_thinking"] = False
    elif "qwen3" in llm_model.lower() and ("192.168." in llm_base or "127.0.0.1" in llm_base or ":11434" in llm_base):
        payload["reasoning_effort"] = "none"

    req = urllib.request.Request(
        endpoint,
        data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
        headers={"Content-Type": "application/json", "Authorization": f"Bearer {llm_key or 'ollama'}"},
        method="POST",
    )
    try:
        with open_llm_url(req, timeout=timeout) as resp:
            body = json.loads(resp.read().decode("utf-8"))
        content = str(body["choices"][0]["message"]["content"] or "").strip()
        if "</think>" in content:
            content = content.split("</think>", 1)[1].strip()
        if content.startswith("```"):
            content = "\n".join(line for line in content.splitlines() if not line.strip().startswith("```")).strip()
        parsed = json.loads(content)
        if not isinstance(parsed, dict):
            return None
    except (urllib.error.URLError, TimeoutError, OSError, ValueError, KeyError, TypeError, json.JSONDecodeError):
        return None

    intent = str(parsed.get("intent") or "").strip().lower()
    if intent not in LLM_ALLOWED_VOICE_INTENTS:
        return None

    if intent == "compose_wechat":
        target = str(parsed.get("target_spoken") or "").strip(" ，,:：。")[:24]
        msg = str(parsed.get("message") or "").strip(" 。")[:300]
        if not target or not msg:
            return None
        return {"intent": "compose_wechat", "target_spoken": target, "message": msg, "nlu": "llm"}

    if intent == "create_t3_task":
        inst = str(parsed.get("instruction") or "").strip()[:300]
        if len(inst) < 2:
            return None
        return {"intent": "create_t3_task", "instruction": inst, "nlu": "llm"}

    if intent == "dismiss":
        if not _CANCEL_CUE_RE.search(text):
            return None
        try:
            did = int(parsed.get("id"))
        except (TypeError, ValueError):
            return None
        if did <= 0:
            return None
        return {"intent": "dismiss", "id": did, "nlu": "llm"}

    if intent == "cancel_focused":
        if not _CANCEL_CUE_RE.search(text):
            return None
        return {"intent": "cancel_focused", "raw": text, "nlu": "llm"}

    if intent == "read_full":
        raw_id = parsed.get("id")
        did_val: int | None = None
        if raw_id is not None and str(raw_id).strip() != "":
            try:
                iv = int(raw_id)
                if iv > 0:
                    did_val = iv
            except (TypeError, ValueError):
                did_val = None
        return {"intent": "read_full", "id": did_val, "nlu": "llm"}

    if intent in ("summary", "next_item", "exit_dialog", "ping"):
        return {"intent": intent, "raw": text, "nlu": "llm"}

    return None
