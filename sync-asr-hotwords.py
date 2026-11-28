#!/usr/bin/env python3
"""Sync Swato group names, core contact aliases, and domain terms into OpenRayneo ASR hotwords."""
from __future__ import annotations

import fcntl
import json
import os
import re
import tempfile
from datetime import datetime, timezone
from pathlib import Path

from hub_config import get_core_hotwords
from voice_resolver import DEFAULT_ALIASES_FILE, load_contact_aliases

OPENRAYNEO_PROFILES_DIR = Path.home() / "Library" / "Application Support" / "OpenRayneo" / "PromptProfiles"
ACTIVE_PROFILE = OPENRAYNEO_PROFILES_DIR / "active.json"

CORE_HOTWORDS = get_core_hotwords()

# Reject phone numbers, pure digits, noisy emoji/punctuation, or long chat titles that poison ASR decoding.
_NOISY_TOKEN_RE = re.compile(r"(?:^\d+$|\d{5,}|[^\w\u4e00-\u9fff\-·\s])")


def collect_hotwords(limit: int = 24) -> list[str]:
    """Collect a compact, exact-orthography hotword list for DashScope Qwen ASR.

    IMPORTANT:
    - NEVER inject homophone typos (e.g. misheard variants) into ASR hotwords! DashScope gives
      every hotword weight=3, so adding typos actively forces misrecognition. Keep homophone
      aliases strictly in `voice_resolver.py` (`~/.config/rayneo-hub/contact-aliases.json`).
    - NEVER dump hundreds of noisy WeChat vault contact strings; keep <= 24 clean domain terms.
    """
    words: list[str] = []
    seen: set[str] = set()

    def add(w: str) -> None:
        s = re.sub(r"[\[\]【】()（）\s]+", " ", w).strip()
        if not (2 <= len(s) <= 10):
            return
        if _NOISY_TOKEN_RE.search(s):
            return
        if s not in seen:
            seen.add(s)
            words.append(s)

    for w in get_core_hotwords():
        add(w)
    # Only include canonical target names (keys), NEVER typo aliases (values)!
    for canonical in load_contact_aliases(DEFAULT_ALIASES_FILE):
        add(canonical)
    # Include explicitly allowlisted WeChat targets only (if clean and concise)
    from poki_wechat_sender import load_allowlist

    for target in sorted(load_allowlist()):
        add(target)
    return words[:limit]


def _atomic_write_text(dest: Path, content: str) -> None:
    with tempfile.NamedTemporaryFile("w", encoding="utf-8", dir=dest.parent, prefix=f".{dest.name}-", suffix=".tmp", delete=False) as tf:
        tf.write(content)
        tf.flush()
        os.fsync(tf.fileno())
        tmp_path = Path(tf.name)
    try:
        tmp_path.replace(dest)
    except Exception:
        tmp_path.unlink(missing_ok=True)
        raise


def main() -> int:
    hotwords = collect_hotwords()
    top_terms = "、".join(hotwords[:14])
    context = f"智能眼镜近场中文语音助手指令。常用词：{top_terms}。"
    OPENRAYNEO_PROFILES_DIR.mkdir(parents=True, exist_ok=True)
    lock_path = OPENRAYNEO_PROFILES_DIR / ".sync-hotwords.lock"
    with lock_path.open("a+", encoding="utf-8") as lock_fh:
        fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX)
        try:
            if ACTIVE_PROFILE.exists():
                old_raw = ACTIVE_PROFILE.read_text(encoding="utf-8")
                profile = json.loads(old_raw)
                old_rev = int(profile.get("revision") or 1)
                archived_revs = [old_rev]
                for p in OPENRAYNEO_PROFILES_DIR.glob("revision-*.json"):
                    m_rev = re.match(r"^revision-(\d+)\.json$", p.name)
                    if m_rev:
                        archived_revs.append(int(m_rev.group(1)))
                old_archive = OPENRAYNEO_PROFILES_DIR / f"revision-{old_rev}.json"
                if not old_archive.exists():
                    _atomic_write_text(old_archive, old_raw)

                new_rev = max(archived_revs) + 1
                profile.setdefault("asr", {})
                profile["asr"]["hotwords"] = hotwords
                profile["asr"]["context"] = context[:400]
                profile["asr"]["languageHints"] = ["zh"]
                profile["asr"]["nearField"] = True
                profile["revision"] = new_rev
                profile["savedAt"] = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

                rendered = json.dumps(profile, ensure_ascii=False, indent=2, sort_keys=True)
                # P2-2 fix: atomic archive write + pre-commit revision check to guard against external writers
                if json.loads(ACTIVE_PROFILE.read_text(encoding="utf-8")).get("revision") != old_rev:
                    raise RuntimeError("active.json revision changed concurrently; retry sync")
                new_archive = OPENRAYNEO_PROFILES_DIR / f"revision-{new_rev}.json"
                _atomic_write_text(new_archive, rendered)
                _atomic_write_text(ACTIVE_PROFILE, rendered)
                print(
                    json.dumps(
                        {
                            "updated_active_profile": True,
                            "revision": new_rev,
                            "nearField": True,
                            "languageHints": profile["asr"]["languageHints"],
                            "hotword_count": len(hotwords),
                            "hotwords": hotwords,
                            "path": str(ACTIVE_PROFILE),
                        },
                        ensure_ascii=False,
                    )
                )
            else:
                out_path = Path.home() / ".config" / "rayneo-hub" / "asr-hotwords.txt"
                out_path.parent.mkdir(parents=True, exist_ok=True)
                out_path.write_text("\n".join(hotwords) + "\n", encoding="utf-8")
                print(json.dumps({"updated_active_profile": False, "hotword_count": len(hotwords), "exported": str(out_path)}, ensure_ascii=False))
        finally:
            fcntl.flock(lock_fh.fileno(), fcntl.LOCK_UN)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
