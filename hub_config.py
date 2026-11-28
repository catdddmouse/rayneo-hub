"""Single Source of Truth configuration registry for RayNeo Hub.

Replaces hardcoded personal project lists, repo paths, base branches, voice aliases,
ASR hotwords, code prefixes, and external sync paths across modules with one
mtime-cached JSON file (`~/.config/rayneo-hub/projects.json`, overridable via
`RAYNEO_PROJECTS_FILE`).

Zero personal/company strings live in this module: when no user config file exists
(e.g., fresh open-source install or CI), clean generic defaults are returned.
"""
from __future__ import annotations

import json
import os
from pathlib import Path
import threading
from typing import Any

DEFAULT_PROJECTS_CONFIG_FILE = Path.home() / ".config" / "rayneo-hub" / "projects.json"

DEFAULT_GENERIC_HOTWORDS: tuple[str, ...] = (
    "文件传输助手",
    "T3",
    "待办汇总",
    "下一条",
    "确认发送",
    "取消",
    "跳过",
    "发消息",
    "派给T3",
    "待拍板",
    "看全文",
    "退出",
)

_CACHE_LOCK = threading.Lock()
_CACHE_STATE: dict[str, Any] = {"key": None, "data": None}


def resolve_projects_config_path(explicit: Path | str | None = None) -> Path:
    if explicit is not None and str(explicit).strip():
        return Path(explicit).expanduser()
    env_override = os.environ.get("RAYNEO_PROJECTS_FILE", "").strip()
    if env_override:
        return Path(env_override).expanduser()
    return DEFAULT_PROJECTS_CONFIG_FILE


def _empty_config() -> dict[str, Any]:
    return {
        "general_display_name": "综合",
        "core_hotwords": list(DEFAULT_GENERIC_HOTWORDS),
        "asr_code_prefixes": [],
        "external_sync": {
            "grok_bus_repo": "",
            "meeting_label": "meeting-todo",
            "digest_latest_path": "",
            "vault_decrypt_script": "",
            "vault_python": "",
            "internal_senders": ["我"],
        },
        "projects": [],
    }


def load_hub_config(path: Path | str | None = None) -> dict[str, Any]:
    """Load and normalize `projects.json` with mtime-based in-process caching."""
    cfg_path = resolve_projects_config_path(path)
    try:
        st = cfg_path.stat()
        cache_key = (str(cfg_path.resolve()), st.st_mtime_ns, st.st_size)
    except OSError:
        return _empty_config()

    with _CACHE_LOCK:
        if _CACHE_STATE["key"] == cache_key and isinstance(_CACHE_STATE["data"], dict):
            return _CACHE_STATE["data"]

    try:
        raw = json.loads(cfg_path.read_text(encoding="utf-8"))
        if not isinstance(raw, dict):
            return _empty_config()
    except (OSError, json.JSONDecodeError):
        return _empty_config()

    out = _empty_config()
    if str(raw.get("general_display_name") or "").strip():
        out["general_display_name"] = str(raw["general_display_name"]).strip()

    if isinstance(raw.get("core_hotwords"), list):
        out["core_hotwords"] = [str(w).strip() for w in raw["core_hotwords"] if str(w).strip()]

    if isinstance(raw.get("asr_code_prefixes"), list):
        prefixes: list[dict[str, Any]] = []
        for entry in raw["asr_code_prefixes"]:
            if not isinstance(entry, dict):
                continue
            canon = str(entry.get("canonical") or "").strip().upper()
            if not canon:
                continue
            homophones = [str(h).strip() for h in (entry.get("homophones") or []) if str(h).strip()]
            prefixes.append({"canonical": canon, "homophones": homophones})
        out["asr_code_prefixes"] = prefixes

    if isinstance(raw.get("external_sync"), dict):
        ext_in = raw["external_sync"]
        ext_out = dict(out["external_sync"])
        for k in ("grok_bus_repo", "meeting_label", "digest_latest_path", "vault_decrypt_script", "vault_python"):
            if k in ext_in and ext_in[k] is not None:
                ext_out[k] = str(ext_in[k]).strip()
        if isinstance(ext_in.get("internal_senders"), list):
            senders = [str(s).strip() for s in ext_in["internal_senders"] if str(s).strip()]
            ext_out["internal_senders"] = senders or ["我"]
        out["external_sync"] = ext_out

    if isinstance(raw.get("projects"), list):
        norm_projects: list[dict[str, Any]] = []
        for p in raw["projects"]:
            if not isinstance(p, dict):
                continue
            pid = str(p.get("id") or "").strip().lower()
            if not pid:
                continue
            norm_projects.append(
                {
                    "id": pid,
                    "display_name": str(p.get("display_name") or pid).strip(),
                    "path": str(Path(str(p.get("path") or "")).expanduser()) if str(p.get("path") or "").strip() else "",
                    "base_branch": str(p.get("base_branch") or "main").strip() or "main",
                    "keywords": [str(k).strip().lower() for k in (p.get("keywords") or []) if str(k).strip()],
                    "voice_aliases": [str(a).strip().lower() for a in (p.get("voice_aliases") or []) if str(a).strip()],
                    "hotwords": [str(h).strip() for h in (p.get("hotwords") or []) if str(h).strip()],
                }
            )
        out["projects"] = norm_projects

    with _CACHE_LOCK:
        _CACHE_STATE["key"] = cache_key
        _CACHE_STATE["data"] = out
    return out


def clear_config_cache() -> None:
    with _CACHE_LOCK:
        _CACHE_STATE["key"] = None
        _CACHE_STATE["data"] = None


def get_project_paths(path: Path | str | None = None) -> dict[str, str]:
    cfg = load_hub_config(path)
    return {p["id"]: p["path"] for p in cfg["projects"] if p.get("path")}


def get_project_base_branches(path: Path | str | None = None) -> dict[str, str]:
    cfg = load_hub_config(path)
    return {p["id"]: p["base_branch"] for p in cfg["projects"]}


def get_project_display_names(path: Path | str | None = None) -> dict[str, str]:
    cfg = load_hub_config(path)
    names = {p["id"]: p["display_name"] for p in cfg["projects"]}
    names["general"] = cfg["general_display_name"]
    return names


def get_valid_projects(path: Path | str | None = None) -> set[str]:
    cfg = load_hub_config(path)
    return {p["id"] for p in cfg["projects"]} | {"general"}


def get_known_projects(path: Path | str | None = None) -> tuple[str, ...]:
    cfg = load_hub_config(path)
    return tuple(p["id"] for p in cfg["projects"])


def get_summary_project_aliases(path: Path | str | None = None) -> tuple[tuple[tuple[str, ...], str], ...]:
    cfg = load_hub_config(path)
    out: list[tuple[tuple[str, ...], str]] = []
    for p in cfg["projects"]:
        aliases = tuple(dict.fromkeys([p["id"], p["display_name"].lower(), *p["voice_aliases"]]))
        out.append((aliases, p["id"]))
    return tuple(out)


def get_explicit_project_alias_map(path: Path | str | None = None) -> dict[str, str]:
    cfg = load_hub_config(path)
    mapping: dict[str, str] = {"general": "general", cfg["general_display_name"].lower(): "general"}
    for p in cfg["projects"]:
        pid = p["id"]
        mapping[pid] = pid
        mapping[p["display_name"].lower()] = pid
        for alias in p["voice_aliases"]:
            mapping[alias.lower()] = pid
    return mapping


def guess_project_id(chat_name: str, text: str = "", *, path: Path | str | None = None) -> str:
    cfg = load_hub_config(path)
    blob = f"{chat_name} {text}".lower()
    for p in cfg["projects"]:
        tokens = [p["id"], p["display_name"].lower(), *p["keywords"], *p["voice_aliases"]]
        if any(tok and tok in blob for tok in tokens):
            return p["id"]
    return "general"


def resolve_project_from_text(
    project: str,
    text: str = "",
    *,
    path: Path | str | None = None,
) -> tuple[str, str]:
    """Resolve an explicit or keyword-matched project to (project_id, local_repo_path)."""
    cfg = load_hub_config(path)
    key = (project or "").strip().lower()
    by_id = {p["id"]: p for p in cfg["projects"]}
    if key in by_id:
        p_path = by_id[key].get("path") or ""
        if p_path and Path(p_path).exists():
            return key, p_path
    blob = f"{project} {text}".lower()
    for p in cfg["projects"]:
        tokens = [p["id"], p["display_name"].lower(), *p["voice_aliases"], *p["keywords"]]
        if any(tok and tok in blob for tok in tokens):
            return p["id"], p.get("path") or ""
    return "", ""


def get_core_hotwords(path: Path | str | None = None) -> list[str]:
    cfg = load_hub_config(path)
    seen: set[str] = set()
    out: list[str] = []
    for w in [*cfg["core_hotwords"], *(hw for p in cfg["projects"] for hw in p["hotwords"])]:
        s = w.strip()
        if s and s not in seen:
            seen.add(s)
            out.append(s)
    return out


def get_asr_code_prefixes(path: Path | str | None = None) -> list[dict[str, Any]]:
    return list(load_hub_config(path)["asr_code_prefixes"])


def get_external_sync_config(path: Path | str | None = None) -> dict[str, Any]:
    return dict(load_hub_config(path)["external_sync"])


def get_digest_latest_path(path: Path | str | None = None) -> Path:
    raw = str(get_external_sync_config(path).get("digest_latest_path") or "").strip()
    if raw:
        return Path(raw).expanduser()
    return Path.home() / ".local" / "share" / "rayneo-hub" / "digest-latest.json"


def get_internal_senders(path: Path | str | None = None) -> frozenset[str]:
    ext = get_external_sync_config(path)
    senders = ext.get("internal_senders") or ["我"]
    return frozenset(str(s).strip() for s in senders if str(s).strip())
