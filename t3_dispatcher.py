"""Official T3 Code thread dispatcher & status reconciler for RayNeo Hub.

Invokes the local sanctioned T3 CLI (`~/.t3/bin/t3 thread start` / `show`)
following ~/.t3/TEAM_GLOBAL.md Task Brief, project base branches, and 5-model routing rules.
"""
from __future__ import annotations

import json
import re
import subprocess
from pathlib import Path
from typing import Any, Callable

from hub_config import (
    get_known_projects,
    get_project_base_branches,
    get_project_paths,
    resolve_project_from_text,
)
from openrayneo_client import DEFAULT_ENV_FILE, get_config

DEFAULT_T3_BIN = Path.home() / ".t3" / "bin" / "t3"

DEFAULT_CODING_PROVIDER = "antigravity"
DEFAULT_CODING_MODEL = "gemini-4-neon"
DEFAULT_CODING_OPTIONS = ("thought_level=xhigh",)

DEFAULT_OPS_PROVIDER = "antigravity"
DEFAULT_OPS_MODEL = "gemini-3.8-flash"
DEFAULT_OPS_OPTIONS = ("thought_level=medium",)

# Dynamically loaded from ~/.config/rayneo-hub/projects.json (zero hardcoded personal paths)
PROJECT_PATHS: dict[str, str] = get_project_paths()
PROJECT_BASE_BRANCHES: dict[str, str] = get_project_base_branches()
KNOWN_PROJECTS = get_known_projects()

_NEGATED_WRITE_RE = re.compile(
    r"(?:不要|别|勿|无需|不用|不必|禁止|严禁|不)\s*(?:去|要)?\s*(?:修改|改动|改写|改为|改成|改|写入|写出|写|编辑|提交|推送|删除|删掉|去掉|移除|重构|修复|部署|发布|迁移|升级|回滚|合并|更新|添加|补充|生成|创建|实现|动代码|动文件)",
    flags=re.IGNORECASE,
)

_WRITE_OR_DEBUG_RE = re.compile(
    r"(?:修复|修改|改动|改一下|改写|改为|改成|把.{0,16}改|重构|新增|增加|添加|补充|生成|创建|实现|编写|写入|写出|写个|写一|更新|开发|优化|升级|迁移|部署|发布|删除|删掉|去掉|移除|回滚|合并|推送|提交代码|调试|排查|报错|故障|崩溃|\bbug\b|\bfix\b|\brefactor\b|\bimplement\b|\bedit\b|\bwrite\b|\bupdate\b|\bcreate\b|\bdeploy\b|\bpr\b)",
    flags=re.IGNORECASE,
)

_READONLY_QUERY_RE = re.compile(
    r"(?:进度|状态|最新提交|最新.*commit|git\s*log|git\s*status|日志|汇总|概览|统计|列表|看一下|查一下|看看|只读|检查一下|readme|到什么地方|进展|情况|报告)",
    flags=re.IGNORECASE,
)

# P1-1 fix: match ONLY thread-specific missing/deleted/archived errors (never generic 'file not found'!)
_THREAD_NOT_FOUND_RE = re.compile(
    r"(?:thread[^.\n]{0,40}(?:not\s+found|does\s+not\s+exist|deleted|archived)|no\s+such\s+thread|unknown\s+thread)",
    flags=re.IGNORECASE,
)


def _parse_options(raw: str, default: tuple[str, ...]) -> list[str]:
    items = [part.strip() for part in re.split(r"[,;\s]+", raw.strip()) if part.strip() and "=" in part]
    return items if items else list(default)


def classify_t3_task_mode(instruction: str) -> str:
    """Classify into 'readonly_ops' (fast model + sticky thread reuse, no worktree) vs 'coding' (isolated worktree)."""
    text = (instruction or "").strip()
    if not text:
        return "coding"
    # P1-12 fix: strip explicit negations like '不要修改，只看状态' before checking write verbs!
    effective = _NEGATED_WRITE_RE.sub(" ", text)
    if _WRITE_OR_DEBUG_RE.search(effective):
        return "coding"
    if _READONLY_QUERY_RE.search(effective):
        return "readonly_ops"
    return "coding"


def resolve_project_path(project: str, text: str = "") -> tuple[str, str]:
    """Resolve an explicit or unambiguous project path from projects.json; NEVER blindly default unknown tasks."""
    return resolve_project_from_text(project, text)


def choose_model_route(
    instruction: str,
    *,
    env_file: Path = DEFAULT_ENV_FILE,
) -> tuple[str, str, list[str]]:
    """Antigravity-first configurable T3 model routing (ZERO hardcoded Opus).

    - Explicit inline overrides (negation-safe & CJK-friendly): '用 flash', '用 orchestrator', '用 codex', '用 grok'
    - Read-only / Ops queries -> T3_OPS_* (default: antigravity / gemini-3.8-flash, thought_level=medium)
    - Coding / Debugging / Research -> T3_DEFAULT_* (default: antigravity / gemini-4-neon, thought_level=xhigh)
    """
    text = (instruction or "").strip()
    # P2-1 fix: strip negated model directives first ('不要 用 Codex' / '不用 codex'), then match non-negated inline triggers!
    stripped_model_neg = re.sub(
        r"(?:不要|别|不用|不必|勿|禁止)\s*(?:去|要)?\s*(?:用|切到?)?\s*(?:flash(?![a-zA-Z0-9_])|orchestrator(?![a-zA-Z0-9_])|编排|codex(?![a-zA-Z0-9_])|grok(?![a-zA-Z0-9_]))",
        " ",
        text,
        flags=re.IGNORECASE,
    )
    inline_prefix = r"(?:^|[，,。；;\s])(?:请|先)?(?:用|切到?)\s*"
    if re.search(inline_prefix + r"flash(?![a-zA-Z0-9_])", stripped_model_neg, flags=re.IGNORECASE):
        return "antigravity", "gemini-3.8-flash", ["thought_level=medium"]
    if re.search(inline_prefix + r"(?:orchestrator(?![a-zA-Z0-9_])|编排)", stripped_model_neg, flags=re.IGNORECASE):
        return "antigravity", "gemini-pro-orchestrator-neon", ["thought_level=high"]
    if re.search(inline_prefix + r"codex(?![a-zA-Z0-9_])", stripped_model_neg, flags=re.IGNORECASE):
        return "codex", "gpt-6.2-sol", ["reasoningEffort=high"]
    if re.search(inline_prefix + r"grok(?![a-zA-Z0-9_])", stripped_model_neg, flags=re.IGNORECASE):
        return "grok", "grok-4.7-build-fast", ["reasoningEffort=high"]

    mode = classify_t3_task_mode(text)
    if mode == "readonly_ops":
        provider = get_config("T3_OPS_PROVIDER", DEFAULT_OPS_PROVIDER, env_file) or DEFAULT_OPS_PROVIDER
        model = get_config("T3_OPS_MODEL", DEFAULT_OPS_MODEL, env_file) or DEFAULT_OPS_MODEL
        options = _parse_options(get_config("T3_OPS_OPTION", "", env_file), DEFAULT_OPS_OPTIONS)
        return provider, model, options

    provider = get_config("T3_DEFAULT_PROVIDER", DEFAULT_CODING_PROVIDER, env_file) or DEFAULT_CODING_PROVIDER
    model = get_config("T3_DEFAULT_MODEL", DEFAULT_CODING_MODEL, env_file) or DEFAULT_CODING_MODEL
    options = _parse_options(get_config("T3_DEFAULT_OPTION", "", env_file), DEFAULT_CODING_OPTIONS)
    return provider, model, options


def build_task_brief(
    project_name: str,
    summary: str,
    instruction: str,
    source_note: str = "RayNeo Hub 拍板",
    *,
    task_mode: str = "coding",
) -> str:
    if task_mode == "readonly_ops":
        return (
            "## 只读巡检 / 查询任务（来自 RayNeo Hub）\n"
            f"- **目标**：{instruction}\n"
            f"- **项目**：`{project_name}`｜来源：{source_note}｜摘要：{summary}\n"
            "- **硬约束**：严格只读查询，禁止修改任何文件、禁止新建分支/提交、禁止触发外部副作用。\n"
            "- **输出要求**：请用简明中文在**前 85 字内直接给出核心结论**（1 屏可读，含关键提交/状态），详细条目换行附在后面供眼镜提词器滚屏展开。\n"
        )
    return (
        "## Task Brief（来自 RayNeo Hub 统一派单）\n"
        f"- **先读规则**：先读取 `~/.t3/TEAM_GLOBAL.md`、`~/.t3/projects/{project_name}.md`（若存在）及仓库根目录 `CLAUDE.md`/`AGENTS.md`/`TEAM.md`。\n"
        f"- **Goal（目标）**：{instruction}\n"
        f"- **来源上下文**：{source_note}｜原始摘要：{summary}\n"
        "- **Files in scope（允许修改）**：仅限完成该目标直接相关的最小文件范围；高危变更（迁移/计费/生产数据/发版/对外副作用）必须先停下汇报等人工拍板。\n"
        "- **Files out of scope（禁止触碰）**：禁止无关重构、禁止遗留无头模拟器或后台 dev server。\n"
        "- **Done-when（验收命令）**：运行对应项目的 lint/test/check 门禁并粘贴原始输出。\n"
        "- **输出要求**：最终回复请用简明中文在**前 85 字内先给核心结论**（1 屏可读），详细说明换行附在后面供眼镜提词器滚屏展开。\n"
        "- **Budget / Timebox**：单线程 ≤ 20 分钟；非琐碎改动交付前由 `codex / gpt-6.2-astra` 或异构模型只读复审。\n"
    )


def _extract_thread_id(parsed: Any) -> tuple[str, str, str]:
    if not isinstance(parsed, dict):
        return "", "", ""
    thread_obj = parsed.get("thread") if isinstance(parsed.get("thread"), dict) else {}
    tid = str(parsed.get("threadId") or thread_obj.get("threadId") or parsed.get("id") or thread_obj.get("id") or "").strip()
    link = str(parsed.get("link") or thread_obj.get("link") or "").strip()
    run_id = str(parsed.get("runId") or thread_obj.get("latestRunId") or "").strip()
    return tid, link, run_id


def dispatch_t3_task(
    *,
    project: str,
    summary: str,
    instruction: str,
    source_note: str = "RayNeo Hub 拍板",
    t3_bin: Path = DEFAULT_T3_BIN,
    dry_run: bool = False,
    reuse_thread_id: str = "",
    env_file: Path = DEFAULT_ENV_FILE,
    runner: Callable[..., subprocess.CompletedProcess] = subprocess.run,
) -> dict[str, Any]:
    proj_name, proj_path = resolve_project_path(project, f"{summary} {instruction}")
    if not proj_name or not proj_path:
        return {
            "status": "needs_project",
            "project": project,
            "error": "无法自动确定目标项目，请在看板选择项目后再确认派单",
        }
    combined = f"{summary} {instruction}"
    task_mode = classify_t3_task_mode(combined)
    provider, model, options = choose_model_route(combined, env_file=env_file)
    title = f"[Hub{'巡检' if task_mode == 'readonly_ops' else '派单'}] {summary[:28]}"
    brief = build_task_brief(proj_name, summary, instruction, source_note, task_mode=task_mode)

    # 1. Read-only Ops sticky thread reuse via `t3 thread send` (preserves prompt cache & avoids worktree creation!)
    sticky_tid = reuse_thread_id.strip() if task_mode == "readonly_ops" else ""
    if sticky_tid:
        send_cmd = [str(t3_bin), "thread", "send", "--json", sticky_tid, "-"]
        if dry_run:
            return {
                "status": "dry_run",
                "task_mode": task_mode,
                "reused_thread": True,
                "thread_id": sticky_tid,
                "project": proj_name,
                "project_path": proj_path,
                "provider": provider,
                "model": model,
                "title": title,
                "cmd": send_cmd,
            }
        try:
            proc_send = runner(send_cmd, input=brief, capture_output=True, text=True, timeout=45)
        except Exception as exc:
            return {
                "status": "outcome_unknown",
                "project": proj_name,
                "error": f"{type(exc).__name__}: {exc}",
            }
        if proc_send.returncode == 0:
            try:
                parsed_send = json.loads((proc_send.stdout or "").strip() or "{}")
            except json.JSONDecodeError:
                return {
                    "status": "outcome_unknown",
                    "project": proj_name,
                    "error": f"invalid_json_stdout:{(proc_send.stdout or '')[:160]}",
                }
            out_tid, out_link, out_run_id = _extract_thread_id(parsed_send)
            return {
                "status": "dispatched",
                "task_mode": task_mode,
                "reused_thread": True,
                "project": proj_name,
                "provider": provider,
                "model": model,
                "title": title,
                "thread_id": out_tid or sticky_tid,
                "run_id": out_run_id,
                "link": out_link,
                "response": parsed_send,
            }
        send_err = ((proc_send.stderr or proc_send.stdout or "").strip())[:300]
        # P1-1 fix: ONLY auto-fallback to starting a new thread when the old thread definitively does NOT exist!
        if not _THREAD_NOT_FOUND_RE.search(send_err):
            return {
                "status": "outcome_unknown",
                "project": proj_name,
                "error": f"thread_send_failed:{send_err}",
            }

    cmd = [
        str(t3_bin),
        "thread",
        "start",
        "--title",
        title,
        "--provider",
        provider,
        "--model",
        model,
        "--json",
    ]
    for opt in options:
        cmd.extend(["--option", opt])
    # Coding tasks ALWAYS get an isolated git worktree; read-only Ops queries run in project root (zero worktree bloat!)
    if task_mode != "readonly_ops" and (Path(proj_path) / ".git").exists():
        cmd.extend(["--worktree", get_project_base_branches().get(proj_name, "main")])
    cmd.extend([proj_path, "-"])

    if dry_run:
        return {
            "status": "dry_run",
            "task_mode": task_mode,
            "reused_thread": False,
            "project": proj_name,
            "project_path": proj_path,
            "provider": provider,
            "model": model,
            "title": title,
            "cmd": cmd,
        }

    try:
        proc = runner(cmd, input=brief, capture_output=True, text=True, timeout=45)
    except Exception as exc:
        return {
            "status": "outcome_unknown",
            "project": proj_name,
            "error": f"{type(exc).__name__}: {exc}",
        }

    stdout = (proc.stdout or "").strip()
    stderr = (proc.stderr or "").strip()
    if proc.returncode != 0:
        return {
            "status": "failed",
            "returncode": proc.returncode,
            "project": proj_name,
            "error": (stderr or stdout)[:300],
        }
    try:
        parsed = json.loads(stdout)
    except json.JSONDecodeError:
        return {
            "status": "outcome_unknown",
            "project": proj_name,
            "error": f"invalid_json_stdout:{stdout[:160]}",
        }

    thread_id, link, run_id = _extract_thread_id(parsed)
    if not thread_id:
        return {
            "status": "outcome_unknown",
            "project": proj_name,
            "error": "missing_thread_id_in_t3_response",
            "response": parsed,
        }
    return {
        "status": "dispatched",
        "task_mode": task_mode,
        "reused_thread": False,
        "project": proj_name,
        "provider": provider,
        "model": model,
        "title": title,
        "thread_id": thread_id,
        "run_id": run_id,
        "link": link,
        "response": parsed,
    }


def _clean_summary_text(text: str, max_len: int = 100) -> str:
    cleaned = re.sub(r"```[\s\S]*?```", " ", text)
    cleaned = re.sub(r"[#*_`>]+", " ", cleaned)
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    return cleaned[:max_len]


def _clean_full_text(text: str, max_len: int = 4000) -> str:
    """Clean markdown noise while keeping clean paragraph line breaks for teleprompter reading."""
    cleaned = re.sub(r"```[^\n]*\n?", "", text)
    cleaned = re.sub(r"\[([^\]]+)\]\([^)]+\)", r"\1", cleaned)
    lines: list[str] = []
    for raw_line in cleaned.splitlines():
        line = re.sub(r"^[#>\s]+", "", raw_line)
        line = re.sub(r"[*_`]+", "", line).strip()
        if line:
            lines.append(line)
    return "\n".join(lines)[:max_len]


def _run_ordinal(run_id: str) -> int | None:
    m = re.search(r":ordinal:(\d+)$", (run_id or "").strip())
    return int(m.group(1)) if m else None


def fetch_t3_thread_status(
    thread_id: str,
    *,
    expected_run_id: str = "",
    messages_limit: int = 12,
    t3_bin: Path = DEFAULT_T3_BIN,
    runner: Callable[..., subprocess.CompletedProcess] = subprocess.run,
) -> dict[str, Any]:
    """Poll `t3 thread show --messages N --json <thread_id>` with strict `(thread_id, run_id)` attribution."""
    tid = thread_id.strip()
    exp_run = expected_run_id.strip()
    if not tid:
        return {"ok": False, "state": "outcome_unknown", "error": "empty_thread_id"}
    cmd = [str(t3_bin), "thread", "show", "--messages", str(max(2, int(messages_limit))), "--json", tid]
    try:
        proc = runner(cmd, capture_output=True, text=True, timeout=20)
    except Exception as exc:
        return {"ok": False, "state": "running", "error": f"{type(exc).__name__}: {exc}"}

    if proc.returncode != 0:
        err_msg = ((proc.stderr or proc.stdout or "").strip())[:240]
        if _THREAD_NOT_FOUND_RE.search(err_msg):
            return {
                "ok": True,
                "thread_id": tid,
                "raw_status": "not_found",
                "state": "failed",
                "not_found": True,
                "link": "",
                "pending_requests": 0,
                "summary": "",
                "full_text": "",
                "error": f"thread_not_found:{err_msg}",
            }
        return {
            "ok": False,
            "state": "running",
            "error": err_msg,
        }
    try:
        data = json.loads((proc.stdout or "").strip())
    except json.JSONDecodeError:
        return {"ok": False, "state": "running", "error": "invalid_json_from_thread_show"}

    thread = data.get("thread") if isinstance(data.get("thread"), dict) else {}
    messages = data.get("messages") if isinstance(data.get("messages"), list) else []
    raw_status = str(thread.get("status") or "").strip().lower()
    latest_run_id = str(thread.get("latestRunId") or "").strip()
    active_run_id = str(thread.get("activeRunId") or "").strip()
    pending_reqs = int(thread.get("pendingRequestCount") or 0)
    pending_bg = thread.get("pendingBackgroundTasks") or []
    link = str(thread.get("link") or "").strip()

    def _extract_run_reply(target_run: str, *, strict_run_match: bool = False) -> tuple[str, str, bool]:
        """Extract assistant reply strictly for target_run (P0-4 cross-run & failed-run guard)."""
        has_any_run_id = any(isinstance(m, dict) and str(m.get("runId") or "").strip() for m in messages)
        if strict_run_match and (not target_run or not has_any_run_id):
            return "", "", False
        for msg in reversed(messages):
            if not isinstance(msg, dict):
                continue
            role = str(msg.get("role") or "").strip().lower()
            msg_run = str(msg.get("runId") or "").strip()
            if not has_any_run_id and role == "user":
                # Latest turn has a user prompt with no subsequent assistant message -> never borrow an earlier turn!
                break
            if role != "assistant":
                continue
            raw_msg = str(msg.get("text") or "").strip()
            if not raw_msg:
                continue
            if target_run and has_any_run_id:
                if msg_run != target_run:
                    continue
            return _clean_summary_text(raw_msg, max_len=100), _clean_full_text(raw_msg, max_len=4000), True
        return "", "", False

    # P0-4 fix: strict per-(thread_id, run_id) state & message attribution!
    distinct_msg_runs = {
        str(m.get("runId") or "").strip()
        for m in messages
        if isinstance(m, dict) and str(m.get("runId") or "").strip()
    }
    latest_ord = _run_ordinal(latest_run_id)
    # Missing run_id on a multi-run thread -> NEVER guess or borrow a later turn's text!
    if (not exp_run or exp_run == "__unknown__") and ((latest_ord is not None and latest_ord > 1) or len(distinct_msg_runs) > 1):
        return {
            "ok": True,
            "thread_id": tid,
            "raw_status": "missing_run_id_multi_turn",
            "latest_run_id": latest_run_id,
            "active_run_id": active_run_id,
            "state": "outcome_unknown",
            "unverified_run": True,
            "link": link,
            "pending_requests": 0,
            "summary": "结果待核对（该线程存在多轮记录且缺少 run 绑定，请点链接核对）",
            "full_text": "",
        }

    if exp_run and latest_run_id and latest_run_id != exp_run:
        exp_ord = _run_ordinal(exp_run)
        if exp_ord is not None and latest_ord is not None and latest_ord < exp_ord:
            # Target run has not started yet on this sticky thread
            return {
                "ok": True,
                "thread_id": tid,
                "raw_status": raw_status,
                "latest_run_id": latest_run_id,
                "active_run_id": active_run_id,
                "state": "running",
                "link": link,
                "pending_requests": 0,
                "summary": "",
                "full_text": "",
            }
        # Thread already advanced to a newer run -> NEVER borrow the newer run's reply or falsely claim done without proof!
        matched_summary, matched_full, found = _extract_run_reply(exp_run, strict_run_match=True)
        if found:
            return {
                "ok": True,
                "thread_id": tid,
                "raw_status": "superseded_run_completed",
                "latest_run_id": latest_run_id,
                "active_run_id": active_run_id,
                "state": "done",
                "link": link,
                "pending_requests": 0,
                "summary": matched_summary,
                "full_text": matched_full,
            }
        return {
            "ok": True,
            "thread_id": tid,
            "raw_status": "superseded_run_unverified",
            "latest_run_id": latest_run_id,
            "active_run_id": active_run_id,
            "state": "outcome_unknown",
            "unverified_run": True,
            "link": link,
            "pending_requests": 0,
            "summary": "结果待核对（该线程已有更新轮次，请点链接查看本轮记录）",
            "full_text": "",
        }

    if pending_reqs > 0 or raw_status == "waiting":
        norm_state = "waiting_input"
    elif active_run_id or raw_status in {"running", "starting", "queued", "preparing"} or bool(pending_bg):
        norm_state = "running"
    elif raw_status == "completed":
        norm_state = "done"
    elif raw_status in {"failed", "cancelled", "interrupted", "rolled_back"}:
        norm_state = "failed"
    else:
        norm_state = "running"

    target_run_for_msg = exp_run or latest_run_id
    last_assistant, last_full, _ = _extract_run_reply(target_run_for_msg)

    return {
        "ok": True,
        "thread_id": tid,
        "raw_status": raw_status,
        "latest_run_id": latest_run_id,
        "active_run_id": active_run_id,
        "state": norm_state,
        "link": link,
        "pending_requests": pending_reqs,
        "summary": last_assistant,
        "full_text": last_full,
    }
