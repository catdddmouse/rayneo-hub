"""External Todo & Meeting Summary Sync + Concise (~100-char) Spoken Brief for RayNeo Hub.

Unifies all daily sources into the single local source of truth (`hub.db`):
  1. Feishu Tasks (`lark-cli task +get-my-tasks --complete=false`) — recent/upcoming 7d active items only, auto-reconciles completed.
  2. Meeting Summaries (configured GitHub repo issues labeled `meeting-todo`) — ~100-char concise per-meeting summary, auto-reconciles closed.
  3. Existing WeChat Swato watch (`swato_client` / `swato_supplier`) and T3 08:35 dev brief (`t3_brief`) in `hub.db`.

Hard safety invariants:
  - External meeting/Feishu items ALWAYS use `action_type='review_only'` (NEVER auto-send WeChat).
  - Spoken glasses briefs are strictly concise (~100-130 chars, zero Markdown, zero raw URLs), matching 15s glasses display timeout.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import re
import shutil
import subprocess
from typing import Any, Callable

from hub_config import (
    get_explicit_project_alias_map,
    get_external_sync_config,
    get_project_display_names,
)
from triage_engine import DecisionItem, _guess_project

_EXT_CFG = get_external_sync_config()
DEFAULT_GROK_BUS_REPO = str(_EXT_CFG.get("grok_bus_repo") or "")
DEFAULT_MEETING_LABEL = str(_EXT_CFG.get("meeting_label") or "meeting-todo")
DEFAULT_LARK_CLI = Path.home() / ".local" / "bin" / "lark-cli"

PROJECT_DISPLAY_NAMES: dict[str, str] = get_project_display_names()

MEETING_SOURCES = {"meeting_grok", "lifelog_openrayneo", "lifelog_share", "lifelog_cli"}
WECHAT_SOURCES = {"swato_client", "swato_supplier"}
FEISHU_SOURCES = {"feishu_task"}
TEST_STALE_SOURCES = {"live_demo", "live_demo_oppo"}


def _default_runner(cmd: list[str], timeout: int = 25) -> subprocess.CompletedProcess[str]:
    return subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)


def compact_spoken_text(raw: str, max_chars: int = 100) -> str:
    """Strip Markdown/URLs/noise and compact into a clean spoken Chinese paragraph <= max_chars."""
    text = str(raw or "").strip()
    if not text:
        return ""
    # Drop optional metadata header lines like "project: my-backend" / "date: 2026-11-27"
    kept_lines: list[str] = []
    for line in text.splitlines():
        s = line.strip()
        if not s:
            continue
        if re.match(r"^(?:project|项目|date|日期|source|来源|url|链接)\s*[:：]\s*\S+$", s, re.IGNORECASE):
            continue
        # Strip leading markdown heading / bullet / checkbox / blockquote markers
        s = re.sub(r"^(?:[#>*•·\-]+|\d+[.、)])\s*(?:\[[ xX]\]\s*)?", "", s)
        s = re.sub(r"https?://\S+", "", s)
        s = re.sub(r"[`*_~]", "", s)
        s = re.sub(r"\s+", " ", s).strip()
        if s:
            kept_lines.append(s)
    joined = "；".join(kept_lines)
    joined = re.sub(r"[;；]{2,}", "；", joined)
    joined = re.sub(r"[。；]\s*；", "。", joined).strip(" ；;，,")
    if len(joined) <= max_chars:
        return joined
    cut = joined[: max(10, max_chars - 1)].rstrip(" ；;，,、:：")
    return cut + "…"


def _parse_iso_dt(raw: str | None) -> datetime | None:
    s = str(raw or "").strip()
    if not s or s.lower() == "none":
        return None
    try:
        if s.endswith("Z"):
            s = s[:-1] + "+00:00"
        dt = datetime.fromisoformat(s)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone(timedelta(hours=8)))
        return dt
    except ValueError:
        return None


def _extract_explicit_project(text: str) -> str:
    m = re.search(r"(?:^|\n)\s*(?:project|项目)\s*[:：]\s*([a-zA-Z0-9_\-\u4e00-\u9fff]+)", text or "", re.IGNORECASE)
    if not m:
        return ""
    val = m.group(1).strip().lower()
    mapping = get_explicit_project_alias_map()
    return mapping.get(val, "")


def _upsert_or_refresh_external(store: Any, item: DecisionItem, *, updated_marker: str = "") -> str:
    """Insert new external decision or refresh existing pending item if upstream changed; never resurrects done/dismissed."""
    now = datetime.now().isoformat(timespec="seconds")
    src_ref_json = json.dumps(item.source_ref, ensure_ascii=False) if item.source_ref else ""
    with store._tx():
        row = store.conn.execute(
            "SELECT id, status, summary, draft_reply, source_ref FROM decisions WHERE dedupe_key = ?",
            (item.dedupe_key,),
        ).fetchone()
        if row is None:
            store.conn.execute(
                """
                INSERT INTO decisions(
                    dedupe_key, source, project, action_type, target_chat,
                    summary, draft_reply, priority, tier, risk, status, revision,
                    source_ref, created_at, updated_at
                ) VALUES (?, ?, ?, 'review_only', ?, ?, ?, ?, ?, 'low', 'pending', 1, ?, ?, ?)
                """,
                (
                    item.dedupe_key,
                    item.source,
                    item.project,
                    item.target_chat,
                    item.summary,
                    item.draft_reply,
                    item.priority,
                    item.tier,
                    src_ref_json,
                    now,
                    now,
                ),
            )
            return "inserted"
        if str(row["status"]) != "pending":
            return "skipped_terminal"
        if (
            str(row["summary"]) != item.summary
            or str(row["draft_reply"]) != item.draft_reply
            or (updated_marker and updated_marker not in str(row["source_ref"] or ""))
        ):
            store.conn.execute(
                """
                UPDATE decisions
                SET project = ?, target_chat = ?, summary = ?, draft_reply = ?,
                    priority = ?, tier = ?, source_ref = ?, updated_at = ?
                WHERE id = ? AND status = 'pending'
                """,
                (
                    item.project,
                    item.target_chat,
                    item.summary,
                    item.draft_reply,
                    item.priority,
                    item.tier,
                    src_ref_json,
                    now,
                    int(row["id"]),
                ),
            )
            return "updated"
        return "unchanged"


def _reconcile_missing_external(
    store: Any,
    *,
    source: str,
    live_keys: set[str],
    exec_status: str,
    exec_note: str,
) -> list[int]:
    """Mark pending rows of `source` whose dedupe_key disappeared upstream as resolved_externally."""
    now = datetime.now().isoformat(timespec="seconds")
    resolved: list[int] = []
    with store._tx():
        rows = store.conn.execute(
            "SELECT id, dedupe_key FROM decisions WHERE source = ? AND status = 'pending'",
            (source,),
        ).fetchall()
        for r in rows:
            if str(r["dedupe_key"]) not in live_keys:
                store.conn.execute(
                    """
                    UPDATE decisions
                    SET status = 'resolved_externally',
                        execution_status = ?,
                        execution_note = ?,
                        revision = revision + 1,
                        updated_at = ?
                    WHERE id = ? AND status = 'pending'
                    """,
                    (exec_status, exec_note[:240], now, int(r["id"])),
                )
                resolved.append(int(r["id"]))
    return resolved


def sync_feishu_tasks(
    store: Any,
    *,
    runner: Callable[[list[str], int], subprocess.CompletedProcess[str]] = _default_runner,
    now: datetime | None = None,
    window_days: int = 7,
    overdue_grace_days: int = 3,
    max_items: int = 10,
    lark_bin: str | None = None,
) -> dict[str, Any]:
    """Pull active/recent incomplete Feishu tasks via local `lark-cli` and auto-reconcile completed ones."""
    exe = lark_bin or shutil.which("lark-cli") or (str(DEFAULT_LARK_CLI) if DEFAULT_LARK_CLI.exists() else "")
    if not exe:
        return {"ok": False, "error": "lark-cli not found", "inserted": 0, "updated": 0, "resolved": []}

    try:
        proc = runner([exe, "task", "+get-my-tasks", "--complete=false", "--page-limit", "40"], 25)
    except Exception as exc:
        return {"ok": False, "error": str(exc), "inserted": 0, "updated": 0, "resolved": []}

    if proc.returncode != 0:
        err = (proc.stderr or proc.stdout or f"rc={proc.returncode}").strip()[:200]
        return {"ok": False, "error": err, "inserted": 0, "updated": 0, "resolved": []}

    try:
        payload = json.loads(proc.stdout or "{}")
    except json.JSONDecodeError as exc:
        return {"ok": False, "error": f"invalid json: {exc}", "inserted": 0, "updated": 0, "resolved": []}

    data = payload.get("data") if isinstance(payload, dict) else {}
    raw_items = (data.get("items") or []) if isinstance(data, dict) else []
    has_more = bool(data.get("has_more")) if isinstance(data, dict) else True

    cur_now = now or datetime.now(timezone(timedelta(hours=8)))
    if cur_now.tzinfo is None:
        cur_now = cur_now.replace(tzinfo=timezone(timedelta(hours=8)))
    recent_cutoff = cur_now - timedelta(days=window_days)
    due_min = cur_now - timedelta(days=overdue_grace_days)
    due_max = cur_now + timedelta(days=window_days)

    all_open_keys: set[str] = set()
    selected: list[tuple[tuple[int, float], dict[str, Any], datetime | None, datetime | None]] = []

    for it in raw_items:
        if not isinstance(it, dict):
            continue
        guid = str(it.get("guid") or "").strip()
        summary = compact_spoken_text(str(it.get("summary") or ""), max_chars=80)
        if not guid or not summary or it.get("completed"):
            continue
        dkey = f"feishu-task-{guid}"
        all_open_keys.add(dkey)

        created_dt = _parse_iso_dt(it.get("created_at"))
        due_dt = _parse_iso_dt(it.get("due_at"))
        is_recent = created_dt is not None and created_dt >= recent_cutoff
        is_due_soon = due_dt is not None and (due_min <= due_dt <= due_max)
        if not (is_recent or is_due_soon):
            continue

        # Sort urgent due-soon tasks first, then newest created
        if due_dt is not None:
            sort_key = (0, due_dt.timestamp())
        else:
            sort_key = (1, -(created_dt.timestamp() if created_dt else 0.0))
        selected.append((sort_key, it, created_dt, due_dt))

    selected.sort(key=lambda x: x[0])
    inserted = 0
    updated = 0
    for _, it, created_dt, due_dt in selected[:max_items]:
        guid = str(it.get("guid") or "").strip()
        raw_summary = compact_spoken_text(str(it.get("summary") or ""), max_chars=85)
        due_tag = ""
        is_urgent = False
        if due_dt is not None:
            due_tag = f"（截止{due_dt.strftime('%m-%d')}）"
            is_urgent = due_dt <= (cur_now + timedelta(hours=36))
        project = _guess_project("", raw_summary)
        item = DecisionItem(
            dedupe_key=f"feishu-task-{guid}",
            source="feishu_task",
            project=project,
            action_type="review_only",
            target_chat="飞书任务",
            summary=raw_summary[:36],
            draft_reply=compact_spoken_text(f"{raw_summary}{due_tag}", max_chars=105),
            priority=1 if is_urgent else 2,
            tier="L2" if is_urgent else "L1",
            risk="low",
            source_ref={
                "guid": guid,
                "created_at": str(it.get("created_at") or ""),
                "due_at": str(it.get("due_at") or ""),
                "url": str(it.get("url") or ""),
            },
        )
        res = _upsert_or_refresh_external(store, item, updated_marker=str(it.get("due_at") or ""))
        if res == "inserted":
            inserted += 1
        elif res == "updated":
            updated += 1

    resolved: list[int] = []
    if not has_more:
        resolved = _reconcile_missing_external(
            store,
            source="feishu_task",
            live_keys=all_open_keys,
            exec_status="completed_feishu",
            exec_note="飞书任务已完成或移除，自动归档",
        )

    return {
        "ok": True,
        "total_open": len(all_open_keys),
        "window_selected": min(len(selected), max_items),
        "inserted": inserted,
        "updated": updated,
        "resolved": resolved,
    }


def sync_grok_meeting_todos(
    store: Any,
    *,
    repo: str = DEFAULT_GROK_BUS_REPO,
    label: str = DEFAULT_MEETING_LABEL,
    runner: Callable[[list[str], int], subprocess.CompletedProcess[str]] = _default_runner,
    max_items: int = 10,
    gh_bin: str | None = None,
) -> dict[str, Any]:
    """Pull concise (~100-char) meeting summaries posted to a configured GitHub issues repo."""
    exe = gh_bin or shutil.which("gh") or ""
    if not exe:
        return {"ok": False, "error": "gh cli not found", "inserted": 0, "updated": 0, "resolved": []}

    limit = max(20, max_items)
    cmd = [
        exe,
        "issue",
        "list",
        "--repo",
        repo,
        "--label",
        label,
        "--state",
        "open",
        "--limit",
        str(limit),
        "--json",
        "number,title,body,updatedAt,url,labels",
    ]
    try:
        proc = runner(cmd, 25)
    except Exception as exc:
        return {"ok": False, "error": str(exc), "inserted": 0, "updated": 0, "resolved": []}

    if proc.returncode != 0:
        err = (proc.stderr or proc.stdout or f"rc={proc.returncode}").strip()[:200]
        return {"ok": False, "error": err, "inserted": 0, "updated": 0, "resolved": []}

    try:
        issues = json.loads(proc.stdout or "[]")
    except json.JSONDecodeError as exc:
        return {"ok": False, "error": f"invalid json: {exc}", "inserted": 0, "updated": 0, "resolved": []}

    if not isinstance(issues, list):
        return {"ok": False, "error": "unexpected gh payload", "inserted": 0, "updated": 0, "resolved": []}

    open_keys: set[str] = set()
    inserted = 0
    updated = 0

    for iss in issues[:max_items]:
        if not isinstance(iss, dict):
            continue
        num = iss.get("number")
        if not isinstance(num, int):
            continue
        title = compact_spoken_text(str(iss.get("title") or ""), max_chars=40) or f"会议#{num}"
        body_raw = str(iss.get("body") or "")
        body_spoken = compact_spoken_text(body_raw, max_chars=110) or title
        project = _extract_explicit_project(body_raw) or _guess_project(title, body_raw)
        updated_at = str(iss.get("updatedAt") or "")
        labels = [str(l.get("name") or "") for l in (iss.get("labels") or []) if isinstance(l, dict)]
        is_urgent = any(
            k.startswith("waiting-") or k in ("urgent", "L2") for k in labels
        ) or any(
            kw in f"{title} {body_spoken}" for kw in ("今天", "今日", "紧急", "阻塞", "马上")
        )
        dkey = f"grok-bus-{num}"
        open_keys.add(dkey)

        item = DecisionItem(
            dedupe_key=dkey,
            source="meeting_grok",
            project=project,
            action_type="review_only",
            target_chat=f"会议:{title[:12]}",
            summary=title[:36],
            draft_reply=body_spoken,
            priority=1 if is_urgent else 2,
            tier="L2" if is_urgent else "L1",
            risk="low",
            source_ref={
                "repo": repo,
                "issue_number": num,
                "url": str(iss.get("url") or ""),
                "updated_at": updated_at,
            },
        )
        res = _upsert_or_refresh_external(store, item, updated_marker=updated_at)
        if res == "inserted":
            inserted += 1
        elif res == "updated":
            updated += 1

    resolved: list[int] = []
    if len(issues) < limit:
        resolved = _reconcile_missing_external(
            store,
            source="meeting_grok",
            live_keys=open_keys,
            exec_status="closed_grok_bus",
            exec_note="会议追踪 Issue 已关闭，自动归档",
        )

    return {
        "ok": True,
        "repo": repo,
        "label": label,
        "open_count": len(open_keys),
        "inserted": inserted,
        "updated": updated,
        "resolved": resolved,
    }


def _collect_deduped_active_rows(store: Any) -> dict[str, list[dict[str, Any]]]:
    """Return active (pending + awaiting_second_confirm) items deduped per (bucket, key) with test noise excluded."""
    today = datetime.now().strftime("%Y-%m-%d")
    rows = store.conn.execute(
        """
        SELECT * FROM decisions
        WHERE status IN ('awaiting_second_confirm', 'pending')
          AND tier IN ('L2', 'L1')
        ORDER BY CASE WHEN status = 'awaiting_second_confirm' THEN 0 ELSE 1 END,
                 CASE WHEN tier = 'L2' THEN 0 ELSE 1 END,
                 priority ASC, id DESC
        LIMIT 120
        """
    ).fetchall()

    buckets: dict[str, list[dict[str, Any]]] = {
        "meeting": [],
        "dev": [],
        "wechat": [],
        "feishu": [],
    }
    seen: set[tuple[str, str]] = set()

    for r in rows:
        d = dict(r)
        src = str(d.get("source") or "")
        chat = str(d.get("target_chat") or "").strip()
        created = str(d.get("created_at") or "")
        # Exclude stale test demo artifacts
        if src in TEST_STALE_SOURCES:
            continue
        if src == "manual" and chat == "文件传输助手" and not created.startswith(today):
            continue

        if src in MEETING_SOURCES:
            bucket = "meeting"
            dedupe_sig = (bucket, str(d.get("dedupe_key") or d["id"]))
        elif src in FEISHU_SOURCES:
            bucket = "feishu"
            dedupe_sig = (bucket, str(d.get("dedupe_key") or d["id"]))
        elif src in WECHAT_SOURCES:
            bucket = "wechat"
            dedupe_sig = (bucket, chat.lower())
        else:
            bucket = "dev"
            dedupe_sig = (bucket, f"{d.get('project')}:{str(d.get('summary') or '')[:16]}")

        if dedupe_sig in seen:
            continue
        seen.add(dedupe_sig)
        buckets[bucket].append(d)

    return buckets


def build_spoken_brief(
    store: Any,
    *,
    scope: str = "all",
    project_filter: str = "",
    max_chars: int = 125,
) -> str:
    """Build a concise (~100-char) natural Chinese spoken summary for RayNeo glasses (fits 15s display)."""
    buckets = _collect_deduped_active_rows(store)

    if scope == "meeting":
        items = buckets["meeting"]
        if not items:
            return "目前没有新的会议录音待办，Grok Bot 总结后会自动同步进来。"
        if len(items) == 1:
            it = items[0]
            body = compact_spoken_text(str(it.get("draft_reply") or it.get("summary") or ""), max_chars=95)
            return compact_spoken_text(f"最近会议总结：{body}", max_chars=max_chars)
        parts = [
            compact_spoken_text(str(it.get("draft_reply") or it.get("summary") or ""), max_chars=36)
            for it in items[:2]
        ]
        return compact_spoken_text(
            f"近期会议待办共{len(items)}项：{'；'.join(parts)}。逐条看请说下一条。",
            max_chars=max_chars,
        )

    if scope == "feishu":
        items = buckets["feishu"]
        if not items:
            return "近7天没有新增或快到期的飞书待办。"
        parts = [compact_spoken_text(str(it.get("summary") or ""), max_chars=22) for it in items[:3]]
        return compact_spoken_text(
            f"近期飞书待办共{len(items)}项，重点是：{'；'.join(parts)}。",
            max_chars=max_chars,
        )

    if scope == "project" and project_filter:
        all_rows = buckets["meeting"] + buckets["dev"] + buckets["wechat"] + buckets["feishu"]
        matched = [r for r in all_rows if str(r.get("project") or "") == project_filter]
        display_names = get_project_display_names()
        label = display_names.get(project_filter, project_filter)
        if not matched:
            return f"{label}目前没有未闭环待办。"
        parts: list[str] = []
        for r in matched[:3]:
            src = str(r.get("source") or "")
            if src in WECHAT_SOURCES:
                parts.append(f"{str(r.get('target_chat') or '')[:10]}:{compact_spoken_text(str(r.get('summary') or ''), 16)}")
            else:
                parts.append(compact_spoken_text(str(r.get("draft_reply") or r.get("summary") or ""), 28))
        return compact_spoken_text(
            f"{label}待办共{len(matched)}项：{'；'.join(parts)}。",
            max_chars=max_chars,
        )

    # Default: "all" — 4-bucket ultra-concise morning/anytime overview (~100-125 chars)
    total = sum(len(v) for v in buckets.values())
    if total == 0:
        return "今天目前没有待处理事项，各项目都已清空。"

    segs: list[str] = []
    if buckets["meeting"]:
        m0 = compact_spoken_text(str(buckets["meeting"][0].get("draft_reply") or buckets["meeting"][0].get("summary") or ""), 28)
        segs.append(f"会议{len(buckets['meeting'])}项（{m0}）")
    if buckets["dev"]:
        proj_counts: dict[str, int] = {}
        display_names = get_project_display_names()
        for r in buckets["dev"]:
            p = display_names.get(str(r.get("project") or "general"), str(r.get("project") or "综合"))
            proj_counts[p] = proj_counts.get(p, 0) + 1
        p_txt = "、".join(f"{k}{v}" for k, v in list(proj_counts.items())[:3])
        segs.append(f"研发{len(buckets['dev'])}项（{p_txt}）")
    if buckets["wechat"]:
        w_names = "、".join(str(r.get("target_chat") or "")[:8] for r in buckets["wechat"][:2])
        segs.append(f"微信待回{len(buckets['wechat'])}个（{w_names}等）" if len(buckets["wechat"]) > 2 else f"微信待回{len(buckets['wechat'])}个（{w_names}）")
    if buckets["feishu"]:
        f0 = compact_spoken_text(str(buckets["feishu"][0].get("summary") or ""), 16)
        segs.append(f"飞书近期{len(buckets['feishu'])}项（{f0}等）" if len(buckets["feishu"]) > 1 else f"飞书近期1项（{f0}）")

    text = f"今日待办共{total}项：" + "；".join(segs) + "。查细项请说会议总结、某项目进度或下一条。"
    return compact_spoken_text(text, max_chars=max_chars)


def write_unified_brief(store: Any, reports_dir: Path) -> dict[str, Any]:
    """Write the single unified daily brief (`today-unified.md` and `today-unified.json`) for T3/Grok/Mac."""
    buckets = _collect_deduped_active_rows(store)
    spoken = build_spoken_brief(store, scope="all", max_chars=130)
    meeting_spoken = build_spoken_brief(store, scope="meeting", max_chars=120)
    now_str = datetime.now().strftime("%Y-%m-%d %H:%M")

    by_project: dict[str, list[dict[str, Any]]] = {}
    for bname, rows in buckets.items():
        for r in rows:
            proj = str(r.get("project") or "general")
            by_project.setdefault(proj, []).append(
                {
                    "id": int(r["id"]),
                    "bucket": bname,
                    "source": r["source"],
                    "tier": r.get("tier") or "L1",
                    "target_chat": r.get("target_chat") or "",
                    "summary": r.get("summary") or "",
                    "brief": compact_spoken_text(str(r.get("draft_reply") or r.get("summary") or ""), 100),
                }
            )

    payload = {
        "generated_at": now_str,
        "spoken_brief": spoken,
        "meeting_brief": meeting_spoken,
        "counts": {k: len(v) for k, v in buckets.items()},
        "total": sum(len(v) for v in buckets.values()),
        "by_project": by_project,
    }

    lines = [
        f"# 今日唯一待办全景（{now_str}）",
        "",
        f"> **眼镜口语版（~100字）**：{spoken}",
        "",
    ]

    sections = [
        ("meeting", "## 一、会议录音待办（每场 ≤100 字）"),
        ("dev", "## 二、研发各需求待拍板"),
        ("feishu", "## 三、飞书近期活跃任务（近 7 天）"),
        ("wechat", "## 四、微信待回复（去重后）"),
    ]
    for key, heading in sections:
        lines.append(heading)
        rows = buckets[key]
        if not rows:
            lines.append("- 无")
        else:
            display_names = get_project_display_names()
            for r in rows[:10]:
                proj = display_names.get(str(r.get("project") or "general"), str(r.get("project") or "综合"))
                brief = compact_spoken_text(str(r.get("draft_reply") or r.get("summary") or ""), 100)
                if key == "wechat":
                    lines.append(f"- `#{r['id']}` [{r.get('tier')}|{proj}] **{r['target_chat']}**：{r['summary']}")
                else:
                    lines.append(f"- `#{r['id']}` [{r.get('tier')}|{proj}] **{r['summary']}** — {brief}")
        lines.append("")

    reports_dir.mkdir(parents=True, exist_ok=True)
    md_path = reports_dir / "today-unified.md"
    json_path = reports_dir / "today-unified.json"
    md_path.write_text("\n".join(lines).strip() + "\n", encoding="utf-8")
    json_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    return {"md_path": str(md_path), "json_path": str(json_path), **payload}


def sync_external_sources(
    store: Any,
    *,
    reports_dir: Path,
    feishu_runner: Callable[[list[str], int], subprocess.CompletedProcess[str]] = _default_runner,
    gh_runner: Callable[[list[str], int], subprocess.CompletedProcess[str]] = _default_runner,
    grok_repo: str = DEFAULT_GROK_BUS_REPO,
    meeting_label: str = DEFAULT_MEETING_LABEL,
) -> dict[str, Any]:
    """Run both external syncers (Feishu tasks + Grok Bus meeting-todo) and refresh `today-unified.md`."""
    try:
        feishu_res = sync_feishu_tasks(store, runner=feishu_runner)
    except Exception as exc:
        feishu_res = {"ok": False, "error": str(exc)}
    try:
        meeting_res = sync_grok_meeting_todos(store, repo=grok_repo, label=meeting_label, runner=gh_runner)
    except Exception as exc:
        meeting_res = {"ok": False, "error": str(exc)}
    brief = write_unified_brief(store, reports_dir)
    return {
        "feishu": feishu_res,
        "meeting_grok": meeting_res,
        "unified_brief": {
            "md_path": brief["md_path"],
            "json_path": brief["json_path"],
            "counts": brief["counts"],
            "total": brief["total"],
            "spoken_brief": brief["spoken_brief"],
        },
    }
