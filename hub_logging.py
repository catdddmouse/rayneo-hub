"""Lightweight, metadata-only structured JSONL diagnostics logger for RayNeo Hub.

Replaces silent `except Exception: pass` blocks with redact-safe structured events so
background errors (HUD drops, DB retries, adapter failures) are diagnosable without
ever persisting API tokens, secrets, or private message plaintext.
"""
from __future__ import annotations

from datetime import datetime
import json
import os
from pathlib import Path
import re
from typing import Any

DEFAULT_EVENTS_LOG = Path.home() / ".local" / "share" / "rayneo-hub" / "logs" / "hub-events.jsonl"

_SECRET_PAT = re.compile(
    r"(?i)(?:(?<![A-Za-z0-9_])(?:sk-[A-Za-z0-9_-]{10,}|avs_[A-Za-z0-9_-]{8,}|gcb_[A-Za-z0-9_-]{10,}|gas_[A-Za-z0-9_-]{10,}|gh[pousr]_[A-Za-z0-9]{16,})|Bearer\s+[A-Za-z0-9_./+-]{10,})"
)


def _redact_detail(text: str, max_len: int = 240) -> str:
    s = _SECRET_PAT.sub("[REDACTED]", str(text or ""))
    s = re.sub(r"[\r\n]+", " ", s).strip()
    return s[:max_len]


def log_event(
    level: str,
    component: str,
    event: str,
    *,
    detail: str = "",
    exc: BaseException | None = None,
    meta: dict[str, Any] | None = None,
    log_path: Path | None = None,
) -> None:
    """Append one JSONL diagnostic event; never raises into caller."""
    try:
        target = log_path
        if target is None:
            env_p = os.environ.get("RAYNEO_EVENTS_LOG", "").strip()
            target = Path(env_p).expanduser() if env_p else DEFAULT_EVENTS_LOG
        target.parent.mkdir(parents=True, exist_ok=True)
        record: dict[str, Any] = {
            "ts": datetime.now().isoformat(timespec="seconds"),
            "level": str(level or "info").lower(),
            "component": str(component or "hub"),
            "event": str(event or "unknown"),
        }
        if detail:
            record["detail"] = _redact_detail(detail)
        if exc is not None:
            record["exc_type"] = type(exc).__name__
            record["exc"] = _redact_detail(str(exc))
        if meta:
            safe_meta: dict[str, Any] = {}
            for k, v in meta.items():
                if isinstance(v, (int, float, bool)) or v is None:
                    safe_meta[str(k)] = v
                else:
                    safe_meta[str(k)] = _redact_detail(str(v), max_len=120)
            record["meta"] = safe_meta
        with target.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(record, ensure_ascii=False) + "\n")
    except Exception:
        pass
