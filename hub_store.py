"""SQLite Single-Source-of-Truth Store & Optimistic-Locking State Machine for RayNeo Hub.

Extracted from approval_hub.py for clean modularity & community co-creation:
  - Thread-safe per-DB-inode schema initialization cache (avoids running WAL + DDL on every HTTP request).
  - Atomic BEGIN IMMEDIATE transactions for Step-1/Step-2 confirmations, caps, jobs, push claims, and callbacks.
  - Built-in TTL housekeeping (`expire_stale_decisions`) for abandoned second-confirm drafts and stale L1 backlogs.
"""
from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timedelta
import inspect
import json
import os
from pathlib import Path
import secrets
import sqlite3
import threading
import time
from typing import Any, Callable, Iterator

from hub_logging import log_event
from t3_dispatcher import fetch_t3_thread_status
from triage_engine import DecisionItem, normalize_action_type

DEFAULT_DB = Path.home() / ".local" / "share" / "rayneo-hub" / "hub.db"
POKI_BREAKER_THRESHOLD = 3

_INIT_DB_LOCK = threading.Lock()
_INITIALIZED_DB_KEYS: set[tuple[str, int]] = set()


def _db_cache_key(db_path: Path) -> tuple[str, int] | None:
    try:
        st = db_path.stat()
        return (str(db_path.resolve()), int(st.st_ino))
    except OSError:
        return None


def reset_schema_init_cache() -> None:
    with _INIT_DB_LOCK:
        _INITIALIZED_DB_KEYS.clear()


class HubStore:
    def __init__(self, db_path: Path = DEFAULT_DB) -> None:
        self.db_path = db_path
        db_path.parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(str(db_path), timeout=15.0, isolation_level=None)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA busy_timeout=15000")
        # Bug #3 fix: run WAL + schema DDL ONCE per (resolved_path, inode) per process instead of every HTTP request!
        db_key = _db_cache_key(db_path)
        need_init = True
        if db_key is not None:
            with _INIT_DB_LOCK:
                need_init = db_key not in _INITIALIZED_DB_KEYS
        if need_init:
            for attempt in range(8):
                try:
                    self.conn.execute("PRAGMA journal_mode=WAL")
                    break
                except sqlite3.OperationalError as exc:
                    if "locked" in str(exc).lower() and attempt < 7:
                        time.sleep(0.05 * (attempt + 1))
                        continue
                    raise
            self._init_schema()
            post_key = _db_cache_key(db_path)
            if post_key is not None:
                with _INIT_DB_LOCK:
                    _INITIALIZED_DB_KEYS.add(post_key)

    @contextmanager
    def _tx(self) -> Iterator[None]:
        self.conn.execute("BEGIN IMMEDIATE")
        try:
            yield
            self.conn.execute("COMMIT")
        except Exception:
            try:
                self.conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise

    def _init_schema(self) -> None:
        self.conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS decisions (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                dedupe_key TEXT UNIQUE NOT NULL,
                source TEXT NOT NULL,
                project TEXT NOT NULL,
                action_type TEXT NOT NULL,
                target_chat TEXT NOT NULL,
                summary TEXT NOT NULL,
                draft_reply TEXT NOT NULL,
                priority INTEGER NOT NULL,
                tier TEXT NOT NULL DEFAULT 'L1',
                risk TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'pending',
                revision INTEGER NOT NULL DEFAULT 1,
                glasses_todo_id TEXT,
                glasses_confirm_todo_id TEXT,
                decision_channel TEXT,
                execution_status TEXT NOT NULL DEFAULT '',
                execution_note TEXT NOT NULL DEFAULT '',
                was_revised INTEGER NOT NULL DEFAULT 0,
                template_key TEXT NOT NULL DEFAULT '',
                source_ref TEXT NOT NULL DEFAULT '',
                notified_at TEXT NOT NULL DEFAULT '',
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS kv (
                k TEXT PRIMARY KEY,
                v TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS jobs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                idempotency_key TEXT UNIQUE NOT NULL,
                decision_id INTEGER NOT NULL,
                decision_revision INTEGER NOT NULL,
                executor TEXT NOT NULL,
                external_ref TEXT NOT NULL DEFAULT '',
                external_url TEXT NOT NULL DEFAULT '',
                state TEXT NOT NULL DEFAULT 'starting',
                result_summary TEXT NOT NULL DEFAULT '',
                error_text TEXT NOT NULL DEFAULT '',
                callback_sent_state TEXT NOT NULL DEFAULT '',
                callback_claiming_key TEXT NOT NULL DEFAULT '',
                callback_claiming_at TEXT NOT NULL DEFAULT '',
                attention_seq INTEGER NOT NULL DEFAULT 0,
                derived_state TEXT NOT NULL DEFAULT '',
                version INTEGER NOT NULL DEFAULT 1,
                attempts INTEGER NOT NULL DEFAULT 1,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS voice_events_seen (
                epoch TEXT NOT NULL,
                sequence INTEGER NOT NULL,
                handled_at TEXT NOT NULL,
                PRIMARY KEY (epoch, sequence)
            );
            CREATE TABLE IF NOT EXISTS push_claims (
                claim_token TEXT PRIMARY KEY,
                claim_date TEXT NOT NULL,
                item_count INTEGER NOT NULL,
                status TEXT NOT NULL,
                created_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS pending_step2_pushes (
                decision_id INTEGER PRIMARY KEY,
                decision_revision INTEGER NOT NULL,
                expected_status TEXT NOT NULL,
                title TEXT NOT NULL,
                body TEXT NOT NULL,
                urgent INTEGER NOT NULL DEFAULT 1,
                attempts INTEGER NOT NULL DEFAULT 0,
                claiming_token TEXT NOT NULL DEFAULT '',
                claiming_at TEXT NOT NULL DEFAULT '',
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS usage_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                event_type TEXT NOT NULL,
                target TEXT NOT NULL DEFAULT '',
                detail TEXT NOT NULL DEFAULT '',
                created_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS grok_dispatches (
                event_id TEXT PRIMARY KEY,
                chat_key TEXT NOT NULL,
                chat_alias TEXT NOT NULL,
                target_chat TEXT NOT NULL,
                project TEXT NOT NULL DEFAULT 'general',
                source TEXT NOT NULL DEFAULT 'wechat_watch',
                fingerprint TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'buffering',
                first_seen_at INTEGER NOT NULL,
                last_seen_at INTEGER NOT NULL,
                sent_at INTEGER NOT NULL DEFAULT 0,
                lease_until INTEGER NOT NULL DEFAULT 0,
                expires_at INTEGER NOT NULL DEFAULT 0,
                decided_at INTEGER NOT NULL DEFAULT 0,
                payload_json TEXT NOT NULL DEFAULT '{}',
                decision_json TEXT NOT NULL DEFAULT '',
                decision_id INTEGER NOT NULL DEFAULT 0,
                error_text TEXT NOT NULL DEFAULT '',
                updated_at TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_grok_dispatches_status ON grok_dispatches(status, last_seen_at);
            CREATE INDEX IF NOT EXISTS idx_grok_dispatches_chat ON grok_dispatches(chat_key, status);
            CREATE TABLE IF NOT EXISTS grok_seen_fingerprints (
                chat_key TEXT NOT NULL,
                fingerprint TEXT NOT NULL,
                event_id TEXT NOT NULL,
                created_at INTEGER NOT NULL,
                PRIMARY KEY (chat_key, fingerprint)
            );
            CREATE TABLE IF NOT EXISTS grok_nonces (
                nonce TEXT PRIMARY KEY,
                expires_at INTEGER NOT NULL
            );
            """
        )
        # P1-10 fix: execute PRAGMA table_info + ALTER TABLE migrations inside ONE BEGIN IMMEDIATE TX so two processes upgrading an older hub.db never race!
        with self._tx():
            cols = {r["name"] for r in self.conn.execute("PRAGMA table_info(decisions)").fetchall()}
            dec_migrations = {
                "tier": "ALTER TABLE decisions ADD COLUMN tier TEXT NOT NULL DEFAULT 'L1'",
                "revision": "ALTER TABLE decisions ADD COLUMN revision INTEGER NOT NULL DEFAULT 1",
                "glasses_confirm_todo_id": "ALTER TABLE decisions ADD COLUMN glasses_confirm_todo_id TEXT",
                "execution_status": "ALTER TABLE decisions ADD COLUMN execution_status TEXT NOT NULL DEFAULT ''",
                "execution_note": "ALTER TABLE decisions ADD COLUMN execution_note TEXT NOT NULL DEFAULT ''",
                "was_revised": "ALTER TABLE decisions ADD COLUMN was_revised INTEGER NOT NULL DEFAULT 0",
                "template_key": "ALTER TABLE decisions ADD COLUMN template_key TEXT NOT NULL DEFAULT ''",
                "source_ref": "ALTER TABLE decisions ADD COLUMN source_ref TEXT NOT NULL DEFAULT ''",
                "notified_at": "ALTER TABLE decisions ADD COLUMN notified_at TEXT NOT NULL DEFAULT ''",
            }
            for col, ddl in dec_migrations.items():
                if col not in cols:
                    self.conn.execute(ddl)

            job_cols = {r["name"] for r in self.conn.execute("PRAGMA table_info(jobs)").fetchall()}
            job_migrations = {
                "attention_seq": "ALTER TABLE jobs ADD COLUMN attention_seq INTEGER NOT NULL DEFAULT 0",
                "derived_state": "ALTER TABLE jobs ADD COLUMN derived_state TEXT NOT NULL DEFAULT ''",
                "callback_claiming_key": "ALTER TABLE jobs ADD COLUMN callback_claiming_key TEXT NOT NULL DEFAULT ''",
                "callback_claiming_at": "ALTER TABLE jobs ADD COLUMN callback_claiming_at TEXT NOT NULL DEFAULT ''",
                "version": "ALTER TABLE jobs ADD COLUMN version INTEGER NOT NULL DEFAULT 1",
            }
            for col, ddl in job_migrations.items():
                if col not in job_cols:
                    self.conn.execute(ddl)

            s2_cols = {r["name"] for r in self.conn.execute("PRAGMA table_info(pending_step2_pushes)").fetchall()}
            s2_migrations = {
                "claiming_token": "ALTER TABLE pending_step2_pushes ADD COLUMN claiming_token TEXT NOT NULL DEFAULT ''",
                "claiming_at": "ALTER TABLE pending_step2_pushes ADD COLUMN claiming_at TEXT NOT NULL DEFAULT ''",
            }
            for col, ddl in s2_migrations.items():
                if col not in s2_cols:
                    self.conn.execute(ddl)

            gd_cols = {r["name"] for r in self.conn.execute("PRAGMA table_info(grok_dispatches)").fetchall()}
            gd_migrations = {
                "lease_until": "ALTER TABLE grok_dispatches ADD COLUMN lease_until INTEGER NOT NULL DEFAULT 0",
                "expires_at": "ALTER TABLE grok_dispatches ADD COLUMN expires_at INTEGER NOT NULL DEFAULT 0",
            }
            for col, ddl in gd_migrations.items():
                if col not in gd_cols:
                    self.conn.execute(ddl)

            # Backfill legacy grok_dispatches leases, deadlines, and seen fingerprints idempotently (Codex R2 P1-3/P1-4)
            self.conn.execute(
                """
                UPDATE grok_dispatches
                SET lease_until = CASE WHEN sent_at > 0 THEN sent_at + 30 ELSE last_seen_at + 30 END,
                    expires_at = CASE WHEN expires_at > 0 THEN expires_at WHEN sent_at > 0 THEN sent_at + 180 ELSE last_seen_at + 180 END
                WHERE status = 'sending' AND lease_until = 0
                """
            )
            self.conn.execute(
                """
                UPDATE grok_dispatches
                SET expires_at = CASE WHEN sent_at > 0 THEN sent_at + 180 ELSE last_seen_at + 180 END
                WHERE status = 'sent' AND expires_at = 0
                """
            )
            self.conn.execute(
                """
                INSERT OR IGNORE INTO grok_seen_fingerprints(chat_key, fingerprint, event_id, created_at)
                SELECT chat_key, fingerprint, event_id, first_seen_at
                FROM grok_dispatches
                WHERE fingerprint != ''
                """
            )

            self.conn.execute(
                "UPDATE decisions SET action_type = 't3_task' WHERE action_type = 'cindy_task' AND status IN ('pending', 'awaiting_second_confirm')"
            )

    def close(self) -> None:
        self.conn.close()

    def get_kv(self, key: str, default: str = "") -> str:
        row = self.conn.execute("SELECT v FROM kv WHERE k = ?", (key,)).fetchone()
        return str(row["v"]) if row else default

    def set_kv(self, key: str, value: str) -> None:
        self.conn.execute(
            "INSERT INTO kv(k, v) VALUES(?, ?) ON CONFLICT(k) DO UPDATE SET v = excluded.v",
            (key, value),
        )

    def log_usage_event(self, event_type: str, target: str = "", detail: str = "") -> None:
        """Record non-sensitive interaction telemetry for 14-day empirical keep/cut validation."""
        now = datetime.now().isoformat(timespec="seconds")
        try:
            self.conn.execute(
                "INSERT INTO usage_events(event_type, target, detail, created_at) VALUES (?, ?, ?, ?)",
                (str(event_type)[:40], str(target)[:40], str(detail)[:80], now),
            )
        except sqlite3.Error:
            pass

    def usage_stats(self, days: int = 14) -> dict[str, Any]:
        cutoff = (datetime.now() - timedelta(days=max(1, int(days)))).isoformat(timespec="seconds")
        rows = self.conn.execute(
            "SELECT event_type, COUNT(*) AS cnt FROM usage_events WHERE created_at >= ? GROUP BY event_type ORDER BY cnt DESC",
            (cutoff,),
        ).fetchall()
        weeks = max(1.0, float(days) / 7.0)
        by_type = {str(r["event_type"]): int(r["cnt"]) for r in rows}
        per_week = {k: round(v / weeks, 2) for k, v in by_type.items()}
        remind_per_day = round(by_type.get("triage_remind_reply", 0) / max(1.0, float(days)), 2)
        return {
            "window_days": int(days),
            "total_events": sum(by_type.values()),
            "counts": by_type,
            "per_week": per_week,
            "cut_candidates_under_3_per_week": [k for k, w in per_week.items() if w < 3.0],
            "remind_reply_per_day": remind_per_day,
            "recommend_revisit_hardware_send": remind_per_day >= 5.0,
        }

    def _increment_counter(self, key: str, delta: int = 1, *, floor_zero: bool = True) -> int:
        if floor_zero and delta < 0:
            self.conn.execute(
                "INSERT INTO kv(k, v) VALUES(?, '0') ON CONFLICT(k) DO UPDATE SET v = CAST(MAX(0, CAST(kv.v AS INTEGER) + ?) AS TEXT)",
                (key, int(delta)),
            )
        else:
            self.conn.execute(
                "INSERT INTO kv(k, v) VALUES(?, ?) ON CONFLICT(k) DO UPDATE SET v = CAST(CAST(kv.v AS INTEGER) + ? AS TEXT)",
                (key, str(max(0, delta)), int(delta)),
            )
        return int(self.get_kv(key, "0") or "0")

    def daily_push_count(self, date_str: str | None = None) -> int:
        day = date_str or datetime.now().strftime("%Y-%m-%d")
        return int(self.get_kv(f"glasses_push_count:{day}", "0") or "0")

    def increment_daily_push(self, delta: int = 1) -> int:
        day = datetime.now().strftime("%Y-%m-%d")
        return self._increment_counter(f"glasses_push_count:{day}", delta)

    def daily_t3_count(self, date_str: str | None = None) -> int:
        day = date_str or datetime.now().strftime("%Y-%m-%d")
        return int(self.get_kv(f"t3_dispatch_count:{day}", "0") or "0")

    def release_t3_slot(self, date_str: str | None = None) -> int:
        day = date_str or datetime.now().strftime("%Y-%m-%d")
        return self._increment_counter(f"t3_dispatch_count:{day}", -1, floor_zero=True)

    def record_poki_outcome(self, ok: bool) -> tuple[int, bool]:
        if ok:
            self.set_kv("poki_consecutive_failures", "0")
            return 0, False
        cnt = self._increment_counter("poki_consecutive_failures", 1)
        return cnt, cnt >= POKI_BREAKER_THRESHOLD

    def is_poki_breaker_open(self) -> bool:
        return int(self.get_kv("poki_consecutive_failures", "0") or "0") >= POKI_BREAKER_THRESHOLD

    def is_voice_event_seen(self, epoch: str, sequence: int) -> bool:
        row = self.conn.execute(
            "SELECT 1 FROM voice_events_seen WHERE epoch = ? AND sequence = ?",
            (epoch or "default", int(sequence)),
        ).fetchone()
        return row is not None

    def _advance_agent_cursor_in_tx(self, cursor: int | None) -> None:
        if cursor is None:
            return
        cur = int(self.get_kv("agent_cursor", "0") or "0")
        if int(cursor) > cur:
            self.set_kv("agent_cursor", str(int(cursor)))

    def _claim_voice_in_tx(
        self,
        voice_event_key: tuple[str, int] | None,
        now: str,
        *,
        voice_cursor: int | None = None,
    ) -> bool:
        if voice_event_key is None:
            return True
        ep, seq = voice_event_key
        eff_ep = ep or "default"
        # P1-11 fix: strictly REJECT stale-epoch events inside the TX so old Bridge epochs NEVER create candidates or approve actions!
        cur_epoch = self.get_kv("agent_epoch", "")
        if cur_epoch and cur_epoch != eff_ep:
            return False
        cur = self.conn.execute(
            "INSERT OR IGNORE INTO voice_events_seen(epoch, sequence, handled_at) VALUES (?, ?, ?)",
            (eff_ep, int(seq), now),
        )
        if cur.rowcount != 1:
            return False
        self._advance_agent_cursor_in_tx(voice_cursor if voice_cursor is not None else seq)
        return True

    def switch_agent_epoch(self, new_epoch: str, *, expected_old_epoch: str | None = None) -> bool:
        """Round-3 + P1-11 fix: CAS-guarded Bridge epoch transition resetting cursor & voice preview atomically."""
        with self._tx():
            cur_epoch = self.get_kv("agent_epoch", "")
            if expected_old_epoch is not None and cur_epoch != expected_old_epoch:
                return False
            self.set_kv("agent_epoch", new_epoch)
            self.set_kv("agent_cursor", "0")
            self.set_voice_preview_binding(None)
            return True

    def atomic_claim_voice_and_bind(self, epoch: str, sequence: int, cursor: int, row: dict[str, Any] | None) -> bool:
        """Round-3 P0 fix: atomically claim voice event, advance cursor, and bind current decision preview in ONE TX."""
        now = datetime.now().isoformat(timespec="seconds")
        with self._tx():
            if not self._claim_voice_in_tx((epoch, sequence), now, voice_cursor=cursor):
                return False
            self.set_voice_preview_binding(row)
            return True

    def claim_voice_event(self, epoch: str, sequence: int, *, cursor: int | None = None) -> bool:
        now = datetime.now().isoformat(timespec="seconds")
        with self._tx():
            return self._claim_voice_in_tx((epoch, sequence), now, voice_cursor=cursor)

    def advance_cursor_if_epoch(self, epoch: str, cursor: int) -> int:
        """P1-11 fix: advance agent_cursor ONLY if agent_epoch still matches the polled epoch."""
        eff_ep = epoch or "default"
        with self._tx():
            cur_epoch = self.get_kv("agent_epoch", "")
            cur_cursor = int(self.get_kv("agent_cursor", "0") or "0")
            if (not cur_epoch or cur_epoch == eff_ep) and int(cursor) > cur_cursor:
                self.set_kv("agent_cursor", str(int(cursor)))
                return int(cursor)
            return cur_cursor

    def get_voice_preview_binding(self) -> dict[str, Any] | None:
        raw = self.get_kv("voice_preview_binding", "")
        if not raw:
            return None
        try:
            obj = json.loads(raw)
            if isinstance(obj, dict) and int(obj.get("decision_id") or 0) > 0:
                return obj
        except Exception:
            pass
        return None

    def set_voice_preview_binding(self, row: dict[str, Any] | None) -> None:
        if not row:
            self.set_kv("voice_preview_binding", "")
            return
        payload = {
            "decision_id": int(row["id"]),
            "revision": int(row.get("revision") or 1),
            "status": str(row["status"]),
        }
        self.set_kv("voice_preview_binding", json.dumps(payload, ensure_ascii=False))

    def atomic_voice_next(self, epoch: str, sequence: int, cursor: int) -> tuple[bool, dict[str, Any] | None, int, int]:
        """Blocker #4: atomically claim voice event + advance cursor + rotate focus + bind voice preview in ONE TX."""
        now = datetime.now().isoformat(timespec="seconds")
        with self._tx():
            if not self._claim_voice_in_tx((epoch, sequence), now, voice_cursor=cursor):
                return False, None, 0, 0
            awaiting = self.list_awaiting_second_confirm(limit=20)
            pending = self.list_pending(limit=20, tiers=("L2", "L1"))
            queue = awaiting + pending
            if not queue:
                self.set_kv("focused_decision_id", "")
                self.set_voice_preview_binding(None)
                return True, None, 0, 0
            fid = self.get_kv("focused_decision_id", "")
            idx = 0
            if fid.isdigit():
                ids = [int(r["id"]) for r in queue]
                if int(fid) in ids:
                    idx = (ids.index(int(fid)) + 1) % len(queue)
            row = queue[idx]
            self.set_kv("focused_decision_id", str(row["id"]))
            self.set_voice_preview_binding(row)
            return True, row, idx + 1, len(queue)

    def atomic_voice_compose_and_arm(
        self,
        item: DecisionItem,
        *,
        target_status: str,
        exec_status: str,
        exec_note: str,
        channel: str,
        voice_event_key: tuple[str, int] | None = None,
        voice_cursor: int | None = None,
    ) -> dict[str, Any] | None:
        """Blocker #4: atomically claim voice event + insert composed item in target_status + bind voice preview in ONE TX."""
        now = datetime.now().isoformat(timespec="seconds")
        action_type = normalize_action_type(item.action_type)
        src_ref_json = json.dumps(item.source_ref, ensure_ascii=False) if item.source_ref else ""
        with self._tx():
            if not self._claim_voice_in_tx(voice_event_key, now, voice_cursor=voice_cursor):
                return None
            exists = self.conn.execute("SELECT id FROM decisions WHERE dedupe_key = ?", (item.dedupe_key,)).fetchone()
            if exists:
                return None
            cur = self.conn.execute(
                """
                INSERT INTO decisions(
                    dedupe_key, source, project, action_type, target_chat,
                    summary, draft_reply, priority, tier, risk, status, revision,
                    decision_channel, execution_status, execution_note,
                    source_ref, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?, ?, ?, ?, ?)
                """,
                (
                    item.dedupe_key, item.source, item.project, action_type, item.target_chat,
                    item.summary, item.draft_reply, item.priority, item.tier, item.risk, target_status,
                    channel, exec_status, exec_note[:300],
                    src_ref_json, now, now,
                ),
            )
            row = self.get_decision(int(cur.lastrowid))
            if row:
                self.set_kv("focused_decision_id", str(row["id"]))
                self.set_voice_preview_binding(row if target_status == "awaiting_second_confirm" else None)
            return row

    def _record_has_approved_decision(self, record_id: str) -> bool:
        if not record_id:
            return False
        rows = self.conn.execute(
            "SELECT source_ref FROM decisions WHERE status = 'approved' AND source_ref != ''"
        ).fetchall()
        for r in rows:
            try:
                ref = json.loads(str(r["source_ref"]))
                if str(ref.get("record_id") or "") == record_id:
                    return True
            except Exception:
                continue
        return False

    def _upsert_items_in_tx(
        self,
        items: list[DecisionItem],
        *,
        now: str,
        flag_approved_sibling_verify: bool = False,
    ) -> list[dict[str, Any]]:
        """Insert or source-revision-update DecisionItems inside an already-open BEGIN IMMEDIATE TX."""
        inserted: list[dict[str, Any]] = []
        approved_rec_cache: dict[str, bool] = {}
        for it in items:
            action_type = normalize_action_type(it.action_type)
            src_ref_json = json.dumps(it.source_ref, ensure_ascii=False) if it.source_ref else ""
            exists = self.conn.execute(
                "SELECT id, status, revision, source_ref FROM decisions WHERE dedupe_key = ?", (it.dedupe_key,)
            ).fetchone()
            if exists:
                if exists["status"] in ("pending", "awaiting_second_confirm") and it.source_ref:
                    try:
                        old_ref = json.loads(exists["source_ref"]) if exists["source_ref"] else {}
                    except json.JSONDecodeError:
                        old_ref = {}
                    old_src_rev = int(old_ref.get("source_revision") or 0)
                    new_src_rev = int(it.source_ref.get("source_revision") or 0)
                    if new_src_rev > old_src_rev:
                        cur = self.conn.execute(
                            """
                            UPDATE decisions
                            SET summary = ?, draft_reply = ?, project = ?, action_type = ?,
                                status = 'pending', glasses_confirm_todo_id = NULL,
                                revision = revision + 1, source_ref = ?, updated_at = ?
                            WHERE id = ? AND status IN ('pending', 'awaiting_second_confirm') AND revision = ?
                            """,
                            (
                                it.summary, it.draft_reply, it.project, action_type, src_ref_json, now,
                                int(exists["id"]), int(exists["revision"]),
                            ),
                        )
                        if cur.rowcount == 1:
                            refreshed = self.get_decision(int(exists["id"]))
                            if refreshed:
                                inserted.append(refreshed)
                continue
            init_status = "archived_l0" if it.tier == "L0" else "pending"
            item_risk = it.risk
            exec_note = ""
            if flag_approved_sibling_verify and it.source_ref and it.source_ref.get("record_id"):
                rec_id = str(it.source_ref["record_id"])
                if rec_id not in approved_rec_cache:
                    approved_rec_cache[rec_id] = self._record_has_approved_decision(rec_id)
                if approved_rec_cache[rec_id]:
                    item_risk = "high"
                    exec_note = "record_revised_after_approval_verify"
            cur = self.conn.execute(
                """
                INSERT INTO decisions(
                    dedupe_key, source, project, action_type, target_chat,
                    summary, draft_reply, priority, tier, risk, status, revision,
                    execution_note, source_ref, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?, ?, ?)
                """,
                (
                    it.dedupe_key, it.source, it.project, action_type, it.target_chat,
                    it.summary, it.draft_reply, it.priority, it.tier, item_risk, init_status,
                    exec_note, src_ref_json, now, now,
                ),
            )
            row = self.get_decision(int(cur.lastrowid))
            if row:
                inserted.append(row)
        return inserted

    def upsert_items(
        self,
        items: list[DecisionItem],
        *,
        voice_event_key: tuple[str, int] | None = None,
        voice_cursor: int | None = None,
        bind_voice_focus: bool = False,
        flag_approved_sibling_verify: bool = False,
    ) -> list[dict[str, Any]]:
        now = datetime.now().isoformat(timespec="seconds")
        with self._tx():
            if not self._claim_voice_in_tx(voice_event_key, now, voice_cursor=voice_cursor):
                return []
            inserted = self._upsert_items_in_tx(
                items,
                now=now,
                flag_approved_sibling_verify=flag_approved_sibling_verify,
            )
            if bind_voice_focus and inserted:
                self.set_kv("focused_decision_id", str(inserted[0]["id"]))
                self.set_voice_preview_binding(inserted[0])
        return inserted

    # ==================== Grok Fast-Bus Persistent State Machine ====================

    def buffer_grok_event(
        self,
        *,
        chat_key: str,
        chat_alias: str,
        target_chat: str,
        project: str,
        source: str,
        fingerprint: str,
        snippets: list[str],
        minutes_waiting: int = 0,
        now_ts: int | None = None,
    ) -> dict[str, Any]:
        """Persist or coalesce an outbound chat burst inside SQLite with permanent snapshot fingerprint dedup."""
        now_i = int(now_ts if now_ts is not None else time.time())
        now_iso = datetime.now().isoformat(timespec="seconds")
        clean_snips = [str(s).strip() for s in snippets if str(s).strip()][-4:]
        with self._tx():
            # Permanent per-snapshot dedup prevents failed/superseded/coalesced snapshots from regenerating!
            seen = self.conn.execute(
                "SELECT event_id FROM grok_seen_fingerprints WHERE chat_key = ? AND fingerprint = ? LIMIT 1",
                (chat_key, fingerprint),
            ).fetchone()
            if seen:
                ev_row = self.conn.execute(
                    "SELECT status FROM grok_dispatches WHERE event_id = ?",
                    (str(seen["event_id"]),),
                ).fetchone()
                return {
                    "action": "duplicate",
                    "event_id": str(seen["event_id"]),
                    "status": str(ev_row["status"]) if ev_row else "seen",
                }

            existing_buf = self.conn.execute(
                """
                SELECT * FROM grok_dispatches
                WHERE chat_key = ? AND status = 'buffering'
                ORDER BY first_seen_at DESC LIMIT 1
                """,
                (chat_key,),
            ).fetchone()
            if existing_buf:
                eid = str(existing_buf["event_id"])
                try:
                    prev_payload = json.loads(str(existing_buf["payload_json"] or "{}"))
                except json.JSONDecodeError:
                    prev_payload = {}
                prev_snips = list(prev_payload.get("snippets") or [])
                merged_snips = list(prev_snips)
                for sn in clean_snips:
                    if sn not in merged_snips:
                        merged_snips.append(sn)
                merged_snips = merged_snips[-4:]
                payload = {
                    "snippets": merged_snips,
                    "minutes_waiting": max(int(prev_payload.get("minutes_waiting") or 0), int(minutes_waiting)),
                }
                self.conn.execute(
                    """
                    UPDATE grok_dispatches
                    SET target_chat = ?, project = ?, fingerprint = ?,
                        last_seen_at = ?, payload_json = ?, updated_at = ?
                    WHERE event_id = ? AND status = 'buffering'
                    """,
                    (
                        target_chat,
                        project,
                        fingerprint,
                        now_i,
                        json.dumps(payload, ensure_ascii=False),
                        now_iso,
                        eid,
                    ),
                )
                self.conn.execute(
                    "INSERT OR IGNORE INTO grok_seen_fingerprints(chat_key, fingerprint, event_id, created_at) VALUES(?, ?, ?, ?)",
                    (chat_key, fingerprint, eid, now_i),
                )
                return {"action": "coalesced", "event_id": eid, "status": "buffering"}

            event_id = f"evt_{secrets.token_hex(8)}"
            payload = {"snippets": clean_snips, "minutes_waiting": int(minutes_waiting)}
            self.conn.execute(
                """
                INSERT INTO grok_dispatches(
                    event_id, chat_key, chat_alias, target_chat, project, source, fingerprint,
                    status, first_seen_at, last_seen_at, payload_json, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, 'buffering', ?, ?, ?, ?)
                """,
                (
                    event_id,
                    chat_key,
                    chat_alias,
                    target_chat,
                    project,
                    source,
                    fingerprint,
                    now_i,
                    now_i,
                    json.dumps(payload, ensure_ascii=False),
                    now_iso,
                ),
            )
            self.conn.execute(
                "INSERT INTO grok_seen_fingerprints(chat_key, fingerprint, event_id, created_at) VALUES(?, ?, ?, ?)",
                (chat_key, fingerprint, event_id, now_i),
            )
            return {"action": "buffered", "event_id": event_id, "status": "buffering"}

    def claim_due_grok_events(
        self,
        *,
        debounce_s: int = 60,
        max_wait_s: int = 120,
        timeout_s: int = 180,
        lease_s: int = 30,
        limit: int = 10,
        now_ts: int | None = None,
    ) -> list[dict[str, Any]]:
        """Atomically claim due events with lease+deadline, superseding any older in-flight sending/sent per chat."""
        claimed: list[dict[str, Any]] = []
        with self._tx():
            # Capture timestamp AFTER acquiring BEGIN IMMEDIATE lock so expired-vs-superseded checks are strictly serialized!
            now_i = int(now_ts if now_ts is not None else time.time())
            now_iso = datetime.now().isoformat(timespec="seconds")
            lease_until = now_i + max(10, int(lease_s))
            expires_at = now_i + max(30, int(timeout_s))
            rows = self.conn.execute(
                """
                SELECT * FROM grok_dispatches
                WHERE status = 'buffering'
                  AND ((? - last_seen_at) >= ? OR (? - first_seen_at) >= ?)
                ORDER BY first_seen_at ASC
                LIMIT ?
                """,
                (now_i, max(0, int(debounce_s)), now_i, max(0, int(max_wait_s)), max(1, int(limit))),
            ).fetchall()
            for r in rows:
                eid = str(r["event_id"])
                ckey = str(r["chat_key"])
                # Recover any already-expired in-flight rows for this chat into local fallback BEFORE superseding active ones!
                expired_prev = self.conn.execute(
                    """
                    SELECT * FROM grok_dispatches
                    WHERE chat_key = ? AND event_id != ?
                      AND (
                        (status = 'sent' AND ((expires_at > 0 AND expires_at <= ?) OR (expires_at = 0 AND sent_at > 0 AND sent_at <= ?)))
                        OR (status = 'sending' AND lease_until > 0 AND lease_until <= ?)
                      )
                    """,
                    (ckey, eid, now_i, now_i - max(30, int(timeout_s)), now_i),
                ).fetchall()
                for er in expired_prev:
                    ed = dict(er)
                    eeid = str(ed["event_id"])
                    reason = "sending_lease_expired_fallback" if str(ed["status"]) == "sending" else "grok_timeout_fallback"
                    ecur = self.conn.execute(
                        """
                        UPDATE grok_dispatches
                        SET status = 'fallback', lease_until = 0, error_text = ?, updated_at = ?
                        WHERE event_id = ? AND status IN ('sending', 'sent')
                        """,
                        (reason, now_iso, eeid),
                    )
                    if ecur.rowcount == 1:
                        fb_item = self._build_fallback_decision_item(ed, reason)
                        fb_ins = self._upsert_items_in_tx([fb_item], now=now_iso)
                        fb_did = int(fb_ins[0]["id"]) if fb_ins else 0
                        if fb_did > 0:
                            self.conn.execute(
                                "UPDATE grok_dispatches SET decision_id = ?, updated_at = ? WHERE event_id = ?",
                                (fb_did, now_iso, eeid),
                            )

                # Strictly ONE active dispatch per chat_key: supersede remaining non-expired sending/sent rows
                self.conn.execute(
                    """
                    UPDATE grok_dispatches
                    SET status = 'superseded', lease_until = 0, updated_at = ?
                    WHERE chat_key = ? AND status IN ('sending', 'sent') AND event_id != ?
                    """,
                    (now_iso, ckey, eid),
                )
                cur = self.conn.execute(
                    """
                    UPDATE grok_dispatches
                    SET status = 'sending', sent_at = ?, lease_until = ?, expires_at = ?, updated_at = ?
                    WHERE event_id = ? AND status = 'buffering'
                    """,
                    (now_i, lease_until, expires_at, now_iso, eid),
                )
                if cur.rowcount == 1:
                    d = dict(r)
                    d["status"] = "sending"
                    d["sent_at"] = now_i
                    d["lease_until"] = lease_until
                    d["expires_at"] = expires_at
                    claimed.append(d)
        return claimed

    def mark_grok_dispatch_sent(self, event_id: str, *, timeout_s: int = 180, now_ts: int | None = None) -> bool:
        with self._tx():
            now_i = int(now_ts if now_ts is not None else time.time())
            now_iso = datetime.now().isoformat(timespec="seconds")
            expires_at = now_i + max(30, int(timeout_s))
            # Only transitions if still `sending` (fast callback may already have moved it to `decided`)
            cur = self.conn.execute(
                """
                UPDATE grok_dispatches
                SET status = 'sent', sent_at = ?, lease_until = 0, expires_at = ?, updated_at = ?
                WHERE event_id = ? AND status = 'sending'
                """,
                (now_i, expires_at, now_iso, event_id),
            )
            return cur.rowcount == 1

    def mark_grok_dispatch_revoked(self, event_id: str, reason: str = "egress_revoked") -> bool:
        now_iso = datetime.now().isoformat(timespec="seconds")
        with self._tx():
            cur = self.conn.execute(
                """
                UPDATE grok_dispatches
                SET status = 'revoked', lease_until = 0, error_text = ?, updated_at = ?
                WHERE event_id = ? AND status IN ('buffering', 'sending')
                """,
                (str(reason)[:200], now_iso, event_id),
            )
            return cur.rowcount == 1

    def _build_fallback_decision_item(self, row: dict[str, Any], reason: str) -> DecisionItem:
        try:
            p = json.loads(str(row.get("payload_json") or "{}"))
        except json.JSONDecodeError:
            p = {}
        snips = [str(s) for s in (p.get("snippets") or []) if str(s).strip()]
        last_txt = snips[-1] if snips else "有新消息待处理"
        target = str(row["target_chat"])
        eid = str(row["event_id"])
        return DecisionItem(
            dedupe_key=f"grok_fallback:{eid}",
            source="grok_fallback",
            project=str(row.get("project") or "general"),
            action_type="wechat_reply",
            target_chat=target,
            summary=(last_txt[:35] + "…" if len(last_txt) > 36 else last_txt) or f"{target}待复核",
            draft_reply="收到，这边核查确认后尽快回复您。",
            priority=2,
            tier="L1",
            risk="high",
            reasons=[reason[:120]],
            context_snippets=snips,
            source_ref={"grok_event_id": eid, "origin_source": str(row.get("source") or "wechat_watch"), "fallback_reason": reason[:120]},
        )

    def atomic_fallback_grok_dispatch(
        self,
        event_id: str,
        *,
        reason: str,
        now_ts: int | None = None,
    ) -> dict[str, Any]:
        """Atomically transition a `sending`/`sent` dispatch to `fallback` AND create its local L1 DecisionItem."""
        now_iso = datetime.now().isoformat(timespec="seconds")
        with self._tx():
            row = self.conn.execute(
                "SELECT * FROM grok_dispatches WHERE event_id = ?",
                (event_id,),
            ).fetchone()
            if not row or str(row["status"]) not in ("sending", "sent"):
                return {"ok": False, "decision_id": 0}
            cur = self.conn.execute(
                """
                UPDATE grok_dispatches
                SET status = 'fallback', lease_until = 0, error_text = ?, updated_at = ?
                WHERE event_id = ? AND status IN ('sending', 'sent')
                """,
                (str(reason)[:300], now_iso, event_id),
            )
            if cur.rowcount != 1:
                return {"ok": False, "decision_id": 0}
            item = self._build_fallback_decision_item(dict(row), reason)
            inserted = self._upsert_items_in_tx([item], now=now_iso)
            did = int(inserted[0]["id"]) if inserted else 0
            if did > 0:
                self.conn.execute(
                    "UPDATE grok_dispatches SET decision_id = ?, updated_at = ? WHERE event_id = ?",
                    (did, now_iso, event_id),
                )
            return {"ok": True, "event_id": event_id, "decision_id": did}

    def atomic_sweep_expired_grok_dispatches(
        self,
        *,
        timeout_s: int = 180,
        now_ts: int | None = None,
    ) -> list[dict[str, Any]]:
        """Atomically recover BOTH timed-out `sent` rows AND crashed `sending` leases -> `fallback` + local DecisionItem."""
        recovered: list[dict[str, Any]] = []
        with self._tx():
            now_i = int(now_ts if now_ts is not None else time.time())
            now_iso = datetime.now().isoformat(timespec="seconds")
            sent_cutoff = now_i - max(10, int(timeout_s))
            rows = self.conn.execute(
                """
                SELECT * FROM grok_dispatches
                WHERE (status = 'sent' AND ((expires_at > 0 AND expires_at <= ?) OR (expires_at = 0 AND sent_at > 0 AND sent_at <= ?)))
                   OR (status = 'sending' AND lease_until > 0 AND lease_until <= ?)
                ORDER BY sent_at ASC
                """,
                (now_i, sent_cutoff, now_i),
            ).fetchall()
            for r in rows:
                d = dict(r)
                eid = str(d["event_id"])
                reason = "sending_lease_expired_fallback" if str(d["status"]) == "sending" else "grok_timeout_fallback"
                cur = self.conn.execute(
                    """
                    UPDATE grok_dispatches
                    SET status = 'fallback', lease_until = 0, error_text = ?, updated_at = ?
                    WHERE event_id = ? AND status IN ('sending', 'sent')
                    """,
                    (reason, now_iso, eid),
                )
                if cur.rowcount != 1:
                    continue
                item = self._build_fallback_decision_item(d, reason)
                inserted = self._upsert_items_in_tx([item], now=now_iso)
                did = int(inserted[0]["id"]) if inserted else 0
                if did > 0:
                    self.conn.execute(
                        "UPDATE grok_dispatches SET decision_id = ?, updated_at = ? WHERE event_id = ?",
                        (did, now_iso, eid),
                    )
                recovered.append({"event_id": eid, "reason": reason, "decision_id": did})
        return recovered

    def atomic_apply_grok_decision(
        self,
        *,
        event_id: str,
        nonce: str,
        track: str,
        summary: str,
        draft_reply: str,
        reason: str = "",
        facts_found: list[str] | None = None,
        decision_raw_json: str = "{}",
        now_ts: int | None = None,
        nonce_ttl_s: int = 600,
    ) -> dict[str, Any]:
        """Single BEGIN IMMEDIATE TX: event/status/deadline check -> nonce claim -> decided -> pinned L1 upsert.

        MVP strictly allows only `SILENT_ARCHIVE` and `QUEUE_DRAFT` (returns zero local `target_chat` to caller).
        """
        if track not in ("SILENT_ARCHIVE", "QUEUE_DRAFT"):
            return {"ok": False, "error": "invalid_track", "http_code": 400}

        facts = [str(f).strip()[:100] for f in (facts_found or []) if str(f).strip()][:3]

        with self._tx():
            # Capture timestamp AFTER acquiring BEGIN IMMEDIATE lock so boundary checks are strictly serialized!
            now_i = int(now_ts if now_ts is not None else time.time())
            now_iso = datetime.now().isoformat(timespec="seconds")

            # 1. Read-only nonce replay check (ignore expired nonces; do NOT write/delete on failed paths!)
            used_nonce = self.conn.execute(
                "SELECT 1 FROM grok_nonces WHERE nonce = ? AND expires_at > ?",
                (nonce, now_i),
            ).fetchone()
            if used_nonce:
                return {"ok": False, "error": "replay_nonce", "http_code": 409}

            # 2. Validate dispatch exists, is active (`sending` or `sent`), and has NOT reached deadline!
            row = self.conn.execute(
                "SELECT * FROM grok_dispatches WHERE event_id = ?",
                (event_id,),
            ).fetchone()
            if not row:
                return {"ok": False, "error": "unknown_event", "http_code": 404}
            status = str(row["status"])
            if status not in ("sending", "sent"):
                return {
                    "ok": False,
                    "error": "already_terminal",
                    "current_status": status,
                    "http_code": 409,
                }
            lease_until = int(row["lease_until"] or 0)
            if status == "sending" and lease_until > 0 and now_i >= lease_until:
                return {"ok": False, "error": "event_expired", "http_code": 409}
            exp_at = int(row["expires_at"] or 0)
            sent_at = int(row["sent_at"] or 0)
            eff_exp = exp_at if exp_at > 0 else (sent_at + 180 if sent_at > 0 else 0)
            if eff_exp > 0 and now_i >= eff_exp:
                return {"ok": False, "error": "event_expired", "http_code": 409}

            # 3. Valid transition confirmed -> prune expired nonces, claim nonce, and move dispatch -> `decided` atomically
            self.conn.execute("DELETE FROM grok_nonces WHERE expires_at <= ?", (now_i,))
            self.conn.execute(
                "INSERT INTO grok_nonces(nonce, expires_at) VALUES(?, ?)",
                (nonce, now_i + max(60, int(nonce_ttl_s))),
            )
            cur = self.conn.execute(
                """
                UPDATE grok_dispatches
                SET status = 'decided', lease_until = 0, decided_at = ?, decision_json = ?, updated_at = ?
                WHERE event_id = ? AND status IN ('sending', 'sent')
                """,
                (now_i, decision_raw_json[:8192], now_iso, event_id),
            )
            if cur.rowcount != 1:
                raise _TxAbort("already_terminal")

            if track == "SILENT_ARCHIVE":
                return {
                    "ok": True,
                    "http_code": 200,
                    "event_id": event_id,
                    "track": "SILENT_ARCHIVE",
                    "effective_tier": "L0",
                    "decision_id": 0,
                }

            pinned_target = str(row["target_chat"])
            project = str(row["project"] or "general")
            item = DecisionItem(
                dedupe_key=f"grok:{event_id}",
                source="grok_triage",
                project=project,
                action_type="wechat_reply",  # CC P0-3: fixed; Grok cannot pick arbitrary executors
                target_chat=pinned_target,   # CC P0-3: strictly pinned from local dispatch record
                summary=(summary.strip() or f"{pinned_target}新消息")[:36],
                draft_reply=draft_reply.strip()[:160],  # Codex P0-3: <=160 chars so 100% fits glasses HUD preview!
                priority=2,
                tier="L1",
                risk="high",                 # CC P0-3: forced high -> mandatory two-step human confirmation
                reasons=[reason[:160]] if reason else [],
                source_ref={
                    "grok_event_id": event_id,
                    "track": track,
                    "reason": reason[:160],
                    "facts_found": facts,
                },
            )
            inserted = self._upsert_items_in_tx([item], now=now_iso)
            did = int(inserted[0]["id"]) if inserted else 0
            if did > 0:
                self.conn.execute(
                    "UPDATE grok_dispatches SET decision_id = ?, updated_at = ? WHERE event_id = ?",
                    (did, now_iso, event_id),
                )
            # Codex P1-5: NEVER echo local `target_chat` or full decision row back to remote Grok caller!
            return {
                "ok": True,
                "http_code": 200,
                "event_id": event_id,
                "track": track,
                "effective_tier": "L1",
                "decision_id": did,
            }

    def get_grok_dispatch(self, event_id: str) -> dict[str, Any] | None:
        row = self.conn.execute(
            "SELECT * FROM grok_dispatches WHERE event_id = ?",
            (event_id,),
        ).fetchone()
        return dict(row) if row else None

    def list_recent_grok_dispatches(self, limit: int = 20) -> list[dict[str, Any]]:
        rows = self.conn.execute(
            "SELECT * FROM grok_dispatches ORDER BY last_seen_at DESC LIMIT ?",
            (max(1, int(limit)),),
        ).fetchall()
        return [dict(r) for r in rows]

    def sync_record_revision(
        self,
        record_id: str,
        new_src_rev: int,
        items: list[DecisionItem],
    ) -> dict[str, Any]:
        """Round-3 fix: single-TX monotonic record sync — reject stale source revisions, upsert active candidates,
        mark deleted candidates non-actionable (`superseded_source`), clear pending step2 pushes, and advance record rev."""
        now = datetime.now().isoformat(timespec="seconds")
        seen_key = f"openrayneo_rec_rev:{record_id}"
        active_keys = {it.dedupe_key for it in items}
        inserted: list[dict[str, Any]] = []
        superseded_ids: list[int] = []
        todos_to_delete: list[str] = []

        with self._tx():
            seen_rev = int(self.get_kv(seen_key, "0") or "0")
            if seen_rev >= new_src_rev:
                return {"stale_source_rev": True, "inserted": [], "invalidated": [], "todos_to_delete": []}

            has_approved = self._record_has_approved_decision(record_id)
            for it in items:
                action_type = normalize_action_type(it.action_type)
                src_ref_json = json.dumps(it.source_ref, ensure_ascii=False) if it.source_ref else ""
                exists = self.conn.execute(
                    "SELECT id, status, revision, source_ref FROM decisions WHERE dedupe_key = ?", (it.dedupe_key,)
                ).fetchone()
                if exists:
                    # P1-14 fix: restore superseded_source back to pending when a newer source revision re-introduces it!
                    if exists["status"] in ("pending", "awaiting_second_confirm", "superseded_source") and it.source_ref:
                        try:
                            old_ref = json.loads(exists["source_ref"]) if exists["source_ref"] else {}
                        except json.JSONDecodeError:
                            old_ref = {}
                        old_src_rev = max(int(old_ref.get("source_revision") or 0), int(old_ref.get("superseded_at_rev") or 0))
                        if new_src_rev > old_src_rev:
                            cur = self.conn.execute(
                                """
                                UPDATE decisions
                                SET summary = ?, draft_reply = ?, project = ?, action_type = ?,
                                    status = 'pending', glasses_todo_id = NULL, glasses_confirm_todo_id = NULL,
                                    notified_at = '', execution_status = '', execution_note = '',
                                    revision = revision + 1, source_ref = ?, updated_at = ?
                                WHERE id = ? AND status IN ('pending', 'awaiting_second_confirm', 'superseded_source') AND revision = ?
                                """,
                                (
                                    it.summary, it.draft_reply, it.project, action_type, src_ref_json, now,
                                    int(exists["id"]), int(exists["revision"]),
                                ),
                            )
                            if cur.rowcount == 1:
                                self.conn.execute("DELETE FROM pending_step2_pushes WHERE decision_id = ?", (int(exists["id"]),))
                                refreshed = self.get_decision(int(exists["id"]))
                                if refreshed:
                                    inserted.append(refreshed)
                    continue
                init_status = "archived_l0" if it.tier == "L0" else "pending"
                item_risk = "high" if has_approved else it.risk
                exec_note = "record_revised_after_approval_verify" if has_approved else ""
                cur = self.conn.execute(
                    """
                    INSERT INTO decisions(
                        dedupe_key, source, project, action_type, target_chat,
                        summary, draft_reply, priority, tier, risk, status, revision,
                        execution_note, source_ref, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?, ?, ?)
                    """,
                    (
                        it.dedupe_key, it.source, it.project, action_type, it.target_chat,
                        it.summary, it.draft_reply, it.priority, it.tier, item_risk, init_status,
                        exec_note, src_ref_json, now, now,
                    ),
                )
                row = self.get_decision(int(cur.lastrowid))
                if row:
                    inserted.append(row)

            # Transition removed unexecuted candidates into non-actionable `superseded_source`
            stale_rows = self.conn.execute(
                "SELECT id, dedupe_key, status, revision, source_ref, glasses_todo_id, glasses_confirm_todo_id "
                "FROM decisions WHERE status IN ('pending', 'awaiting_second_confirm') AND source_ref != ''"
            ).fetchall()
            for r in stale_rows:
                if str(r["dedupe_key"]) in active_keys:
                    continue
                try:
                    ref = json.loads(str(r["source_ref"]))
                except json.JSONDecodeError:
                    continue
                if str(ref.get("record_id") or "") != record_id:
                    continue
                ref["superseded_at_rev"] = new_src_rev
                cur = self.conn.execute(
                    """
                    UPDATE decisions
                    SET status = 'superseded_source', glasses_todo_id = NULL, glasses_confirm_todo_id = NULL,
                        notified_at = '', revision = revision + 1, execution_status = 'superseded_source',
                        execution_note = 'deleted_from_source_record', source_ref = ?, updated_at = ?
                    WHERE id = ? AND status IN ('pending', 'awaiting_second_confirm') AND revision = ?
                    """,
                    (json.dumps(ref, ensure_ascii=False), now, int(r["id"]), int(r["revision"])),
                )
                if cur.rowcount == 1:
                    superseded_ids.append(int(r["id"]))
                    self.conn.execute("DELETE FROM pending_step2_pushes WHERE decision_id = ?", (int(r["id"]),))
                    for col in ("glasses_todo_id", "glasses_confirm_todo_id"):
                        val = str(r[col] or "")
                        if val and not val.startswith(("push-", "claiming-")):
                            todos_to_delete.append(val)

            self.set_kv(seen_key, str(new_src_rev))

        return {
            "stale_source_rev": False,
            "inserted": inserted,
            "invalidated": superseded_ids,
            "todos_to_delete": todos_to_delete,
        }

    def _upsert_step2_push_in_tx(
        self,
        *,
        decision_id: int,
        decision_revision: int,
        expected_status: str,
        title: str,
        body: str,
        urgent: bool,
        now: str,
    ) -> None:
        self.conn.execute(
            """
            INSERT INTO pending_step2_pushes(
                decision_id, decision_revision, expected_status, title, body, urgent, attempts, claiming_token, claiming_at, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, 0, '', '', ?, ?)
            ON CONFLICT(decision_id) DO UPDATE SET
                decision_revision = excluded.decision_revision,
                expected_status = excluded.expected_status,
                title = excluded.title,
                body = excluded.body,
                urgent = excluded.urgent,
                attempts = 0,
                claiming_token = '',
                claiming_at = '',
                updated_at = excluded.updated_at
            """,
            (int(decision_id), int(decision_revision), expected_status, title[:80], body[:240], 1 if urgent else 0, now, now),
        )

    def enqueue_step2_push(
        self,
        *,
        decision_id: int,
        decision_revision: int,
        expected_status: str,
        title: str,
        body: str,
        urgent: bool = True,
    ) -> None:
        now = datetime.now().isoformat(timespec="seconds")
        with self._tx():
            self._upsert_step2_push_in_tx(
                decision_id=decision_id,
                decision_revision=decision_revision,
                expected_status=expected_status,
                title=title,
                body=body,
                urgent=urgent,
                now=now,
            )

    def atomic_claim_step2_push(
        self,
        decision_id: int,
        decision_revision: int,
        *,
        stale_claim_s: float = 45.0,
    ) -> str:
        """P1-10 fix: atomically claim a pending Step-2 push so mobile HTTP + watcher NEVER double-send."""
        now_dt = datetime.now()
        now_iso = now_dt.isoformat(timespec="seconds")
        cutoff_iso = (now_dt - timedelta(seconds=stale_claim_s)).isoformat(timespec="seconds")
        token = f"s2-{secrets.token_hex(6)}"
        with self._tx():
            cur = self.conn.execute(
                """
                UPDATE pending_step2_pushes
                SET claiming_token = ?, claiming_at = ?, updated_at = ?
                WHERE decision_id = ? AND decision_revision = ?
                  AND (claiming_token = '' OR claiming_at = '' OR claiming_at < ?)
                """,
                (token, now_iso, now_iso, int(decision_id), int(decision_revision), cutoff_iso),
            )
            return token if cur.rowcount == 1 else ""

    def clear_step2_push(
        self,
        decision_id: int,
        *,
        decision_revision: int | None = None,
        claim_token: str | None = None,
    ) -> None:
        with self._tx():
            where = "decision_id = ?"
            params: list[Any] = [int(decision_id)]
            if decision_revision is not None:
                where += " AND decision_revision = ?"
                params.append(int(decision_revision))
            if claim_token is not None:
                where += " AND claiming_token = ?"
                params.append(claim_token)
            self.conn.execute(f"DELETE FROM pending_step2_pushes WHERE {where}", params)

    def list_pending_step2_pushes(self) -> list[dict[str, Any]]:
        rows = self.conn.execute("SELECT * FROM pending_step2_pushes ORDER BY updated_at ASC").fetchall()
        return [dict(r) for r in rows]

    def bump_step2_push_attempt(self, decision_id: int, decision_revision: int, *, claim_token: str | None = None) -> None:
        now = datetime.now().isoformat(timespec="seconds")
        with self._tx():
            where = "decision_id = ? AND decision_revision = ?"
            params: list[Any] = [now, int(decision_id), int(decision_revision)]
            if claim_token is not None:
                where += " AND claiming_token = ?"
                params.append(claim_token)
            self.conn.execute(
                f"UPDATE pending_step2_pushes SET attempts = attempts + 1, claiming_token = '', claiming_at = '', updated_at = ? WHERE {where}",
                params,
            )

    def invalidate_stale_record_candidates(self, record_id: str, new_src_rev: int, active_dedupe_keys: set[str]) -> list[int]:
        """Blocker #7: invalidate old unexecuted previews from the same record_id when bullets were reworded/deleted."""
        now = datetime.now().isoformat(timespec="seconds")
        invalidated: list[int] = []
        with self._tx():
            rows = self.conn.execute(
                "SELECT id, dedupe_key, status, revision, source_ref FROM decisions WHERE status IN ('pending', 'awaiting_second_confirm') AND source_ref != ''"
            ).fetchall()
            for r in rows:
                if str(r["dedupe_key"]) in active_dedupe_keys:
                    continue
                try:
                    ref = json.loads(str(r["source_ref"]))
                except json.JSONDecodeError:
                    continue
                if str(ref.get("record_id") or "") != record_id:
                    continue
                if int(ref.get("invalidated_at_rev") or 0) > 0 and str(r["status"]) == "pending":
                    continue
                seen_rev = max(int(ref.get("source_revision") or 0), int(ref.get("invalidated_at_rev") or 0))
                if seen_rev >= new_src_rev:
                    continue
                ref["invalidated_at_rev"] = new_src_rev
                cur = self.conn.execute(
                    """
                    UPDATE decisions
                    SET status = 'pending', glasses_confirm_todo_id = NULL,
                        revision = revision + 1, execution_note = 'source_record_revised_review',
                        source_ref = ?, updated_at = ?
                    WHERE id = ? AND status IN ('pending', 'awaiting_second_confirm') AND revision = ?
                    """,
                    (json.dumps(ref, ensure_ascii=False), now, int(r["id"]), int(r["revision"])),
                )
                if cur.rowcount == 1:
                    invalidated.append(int(r["id"]))
        return invalidated

    def get_decision(self, decision_id: int) -> dict[str, Any] | None:
        row = self.conn.execute("SELECT * FROM decisions WHERE id = ?", (decision_id,)).fetchone()
        return dict(row) if row else None

    def list_pending(self, limit: int = 10, tiers: tuple[str, ...] = ("L2", "L1")) -> list[dict[str, Any]]:
        placeholders = ",".join("?" for _ in tiers)
        rows = self.conn.execute(
            f"SELECT * FROM decisions WHERE status = 'pending' AND tier IN ({placeholders}) "
            "ORDER BY CASE tier WHEN 'L2' THEN 0 ELSE 1 END, priority ASC, id ASC LIMIT ?",
            (*tiers, limit),
        ).fetchall()
        return [dict(r) for r in rows]

    def list_awaiting_second_confirm(self, limit: int = 20) -> list[dict[str, Any]]:
        rows = self.conn.execute(
            "SELECT * FROM decisions WHERE status = 'awaiting_second_confirm' ORDER BY id ASC LIMIT ?",
            (limit,),
        ).fetchall()
        return [dict(r) for r in rows]

    def list_for_date(self, date_str: str | None = None) -> list[dict[str, Any]]:
        day = date_str or datetime.now().strftime("%Y-%m-%d")
        rows = self.conn.execute(
            "SELECT * FROM decisions WHERE created_at LIKE ? OR updated_at LIKE ? ORDER BY id ASC",
            (f"{day}%", f"{day}%"),
        ).fetchall()
        return [dict(r) for r in rows]

    def attach_glasses_todo(self, decision_id: int, todo_id: str) -> None:
        now = datetime.now().isoformat(timespec="seconds")
        with self._tx():
            self.conn.execute(
                "UPDATE decisions SET glasses_todo_id = NULL WHERE glasses_todo_id = ? AND id != ?",
                (todo_id, decision_id),
            )
            self.conn.execute(
                "UPDATE decisions SET glasses_confirm_todo_id = NULL WHERE glasses_confirm_todo_id = ? AND id != ?",
                (todo_id, decision_id),
            )
            self.conn.execute(
                "UPDATE decisions SET glasses_todo_id = ?, notified_at = ?, updated_at = ? WHERE id = ?",
                (todo_id, now, now, decision_id),
            )

    def attach_confirm_todo(self, decision_id: int, todo_id: str, *, expected_revision: int | None = None) -> bool:
        """Blocker #5: conditionally bind confirm todo ONLY when (status='awaiting_second_confirm' AND revision=expected_revision)."""
        now = datetime.now().isoformat(timespec="seconds")
        with self._tx():
            if expected_revision is not None:
                cur = self.conn.execute(
                    """
                    UPDATE decisions SET glasses_confirm_todo_id = ?, updated_at = ?
                    WHERE id = ? AND status = 'awaiting_second_confirm' AND revision = ?
                    """,
                    (todo_id, now, decision_id, int(expected_revision)),
                )
                if cur.rowcount != 1:
                    return False
            else:
                cur = self.conn.execute(
                    "UPDATE decisions SET glasses_confirm_todo_id = ?, updated_at = ? WHERE id = ?",
                    (todo_id, now, decision_id),
                )
                if cur.rowcount != 1:
                    return False
            self.conn.execute(
                "UPDATE decisions SET glasses_todo_id = NULL WHERE glasses_todo_id = ? AND id != ?",
                (todo_id, decision_id),
            )
            self.conn.execute(
                "UPDATE decisions SET glasses_confirm_todo_id = NULL WHERE glasses_confirm_todo_id = ? AND id != ?",
                (todo_id, decision_id),
            )
            return True

    def atomic_claim_remote_push_batch(
        self,
        *,
        tiers: tuple[str, ...],
        max_items: int,
        daily_cap: int,
        claim_date: str | None = None,
    ) -> tuple[str, list[dict[str, Any]], bool]:
        """Blocker #6: atomically reserve remote push rows, original-date quota & persistent `push_claims` row."""
        day = claim_date or datetime.now().strftime("%Y-%m-%d")
        key = f"glasses_push_count:{day}"
        claim_token = f"claiming-{secrets.token_hex(6)}"
        placeholders = ",".join("?" for _ in tiers)
        now = datetime.now().isoformat(timespec="seconds")
        with self._tx():
            used = int(self.get_kv(key, "0") or "0")
            remaining = max(0, daily_cap - used)
            eligible = self.conn.execute(
                f"SELECT * FROM decisions WHERE status = 'pending' AND tier IN ({placeholders}) "
                "AND (glasses_todo_id IS NULL OR glasses_todo_id = '') "
                "ORDER BY CASE tier WHEN 'L2' THEN 0 ELSE 1 END, priority ASC, id ASC LIMIT ?",
                (*tiers, max_items),
            ).fetchall()
            eligible_rows = [dict(r) for r in eligible]
            if not eligible_rows:
                return "", [], False
            if remaining <= 0:
                return "", [], True
            batch_limit = min(len(eligible_rows), remaining, 4)
            batch = eligible_rows[:batch_limit]
            capped = len(eligible_rows) > remaining
            for r in batch:
                self.conn.execute(
                    "UPDATE decisions SET glasses_todo_id = ?, updated_at = ? WHERE id = ? AND (glasses_todo_id IS NULL OR glasses_todo_id = '')",
                    (claim_token, now, int(r["id"])),
                )
            self.conn.execute(
                "INSERT INTO push_claims(claim_token, claim_date, item_count, status, created_at) VALUES (?, ?, ?, 'claiming', ?)",
                (claim_token, day, len(batch), now),
            )
            self._increment_counter(key, len(batch))
            return claim_token, batch, capped

    def finalize_remote_push_claim(self, claim_token: str, decision_ids: list[int]) -> None:
        now = datetime.now().isoformat(timespec="seconds")
        with self._tx():
            self.conn.execute("UPDATE push_claims SET status = 'sent' WHERE claim_token = ? AND status = 'claiming'", (claim_token,))
            for did in decision_ids:
                self.conn.execute(
                    "UPDATE decisions SET glasses_todo_id = ?, notified_at = ?, updated_at = ? WHERE id = ? AND glasses_todo_id = ?",
                    (f"push-{did}", now, now, int(did), claim_token),
                )

    def release_remote_push_claim(self, claim_token: str) -> bool:
        """Blocker #6: idempotently refund quota to the ORIGINAL claim_date (never across midnight!) and clear rows."""
        now = datetime.now().isoformat(timespec="seconds")
        with self._tx():
            row = self.conn.execute(
                "SELECT claim_date, item_count FROM push_claims WHERE claim_token = ? AND status = 'claiming'",
                (claim_token,),
            ).fetchone()
            if not row:
                return False
            claim_date = str(row["claim_date"])
            count = int(row["item_count"])
            self.conn.execute("UPDATE push_claims SET status = 'released' WHERE claim_token = ? AND status = 'claiming'", (claim_token,))
            self.conn.execute("UPDATE decisions SET glasses_todo_id = NULL, updated_at = ? WHERE glasses_todo_id = ?", (now, claim_token))
            self._increment_counter(f"glasses_push_count:{claim_date}", -abs(count), floor_zero=True)
            return True

    def recover_stranded_push_claims(self, older_than_s: float = 60.0) -> list[str]:
        """Blocker #6: surface stranded `claiming-*` push batches as outcome_unknown instead of hanging forever."""
        now_dt = datetime.now()
        now_iso = now_dt.isoformat(timespec="seconds")
        recovered: list[str] = []
        with self._tx():
            rows = self.conn.execute("SELECT claim_token, created_at FROM push_claims WHERE status = 'claiming'").fetchall()
            for r in rows:
                try:
                    age = (now_dt - datetime.fromisoformat(str(r["created_at"]))).total_seconds()
                except ValueError:
                    age = older_than_s
                if age < older_than_s:
                    continue
                tok = str(r["claim_token"])
                cur = self.conn.execute("UPDATE push_claims SET status = 'outcome_unknown' WHERE claim_token = ? AND status = 'claiming'", (tok,))
                if cur.rowcount == 1:
                    self.conn.execute(
                        "UPDATE decisions SET glasses_todo_id = 'push-unknown-' || id, execution_note = 'push_delivery_outcome_unknown', updated_at = ? WHERE glasses_todo_id = ?",
                        (now_iso, tok),
                    )
                    recovered.append(tok)
        return recovered

    def finalize_direct_todo_claim(self, claim_token: str, decision_id: int, event_id: str) -> None:
        """P1-13 fix: finalize one direct-glasses todo item from an atomically claimed batch."""
        now = datetime.now().isoformat(timespec="seconds")
        with self._tx():
            self.conn.execute(
                "UPDATE decisions SET glasses_todo_id = NULL WHERE glasses_todo_id = ? AND id != ?",
                (event_id, int(decision_id)),
            )
            self.conn.execute(
                "UPDATE decisions SET glasses_todo_id = ?, notified_at = ?, updated_at = ? WHERE id = ? AND glasses_todo_id = ?",
                (event_id, now, now, int(decision_id), claim_token),
            )

    def mark_direct_todo_unknown(self, claim_token: str, decision_id: int, event_id: str = "") -> None:
        """P1-13 fix: record uncertain Bridge add_todo outcome (readBack=False / timeout) without refunding quota or double-creating."""
        now = datetime.now().isoformat(timespec="seconds")
        marker = event_id.strip() or f"todo-unknown-{int(decision_id)}"
        with self._tx():
            self.conn.execute(
                """
                UPDATE decisions
                SET glasses_todo_id = ?, execution_note = 'todo_outcome_unknown', updated_at = ?
                WHERE id = ? AND glasses_todo_id = ?
                """,
                (marker, now, int(decision_id), claim_token),
            )

    def complete_direct_todo_batch_claim(
        self,
        claim_token: str,
        succeeded_ids: list[int],
        *,
        unknown_ids: list[int] | tuple[int, ...] = (),
    ) -> None:
        """P1-13 fix: finalize batch claim and refund original-date quota strictly for items with definite rejection (never uncertain ones)."""
        now = datetime.now().isoformat(timespec="seconds")
        with self._tx():
            row = self.conn.execute(
                "SELECT claim_date, item_count FROM push_claims WHERE claim_token = ? AND status = 'claiming'",
                (claim_token,),
            ).fetchone()
            if not row:
                return
            claim_date = str(row["claim_date"])
            total = int(row["item_count"])
            consumed = len(set(succeeded_ids) | set(unknown_ids))
            failed_cnt = max(0, total - consumed)
            self.conn.execute("UPDATE decisions SET glasses_todo_id = NULL, updated_at = ? WHERE glasses_todo_id = ?", (now, claim_token))
            final_claim_status = "sent" if succeeded_ids else ("outcome_unknown" if unknown_ids else "released")
            self.conn.execute(
                "UPDATE push_claims SET status = ? WHERE claim_token = ? AND status = 'claiming'",
                (final_claim_status, claim_token),
            )
            if failed_cnt > 0:
                self._increment_counter(f"glasses_push_count:{claim_date}", -failed_cnt, floor_zero=True)

    def transition_status(
        self,
        decision_id: int,
        expected_statuses: tuple[str, ...],
        new_status: str,
        channel: str,
        *,
        expected_revision: int | None = None,
        new_draft: str | None = None,
        bump_revision: bool = False,
        exec_status: str | None = None,
        exec_note: str | None = None,
        voice_event_key: tuple[str, int] | None = None,
        voice_cursor: int | None = None,
        voice_binding_mode: str = "none",
        step2_push_payload: dict[str, Any] | None = None,
    ) -> dict[str, Any] | None:
        now = datetime.now().isoformat(timespec="seconds")
        placeholders = ",".join("?" for _ in expected_statuses)
        sets = ["status = ?", "decision_channel = ?", "updated_at = ?"]
        params: list[Any] = [new_status, channel, now]
        if new_draft is not None:
            sets.extend(["draft_reply = ?", "was_revised = 1", "glasses_confirm_todo_id = NULL"])
            params.append(new_draft[:300])
            bump_revision = True
        if bump_revision:
            sets.append("revision = revision + 1")
        if exec_status is not None:
            sets.append("execution_status = ?")
            params.append(exec_status)
        if exec_note is not None:
            sets.append("execution_note = ?")
            params.append(exec_note[:300])
        where = f"id = ? AND status IN ({placeholders})"
        params.append(decision_id)
        params.extend(expected_statuses)
        if expected_revision is not None:
            where += " AND revision = ?"
            params.append(int(expected_revision))
        with self._tx():
            if not self._claim_voice_in_tx(voice_event_key, now, voice_cursor=voice_cursor):
                return None
            cur = self.conn.execute(f"UPDATE decisions SET {', '.join(sets)} WHERE {where}", params)
            if cur.rowcount != 1:
                raise _TxAbort()
            if new_status != "awaiting_second_confirm" or new_draft is not None:
                self.conn.execute("DELETE FROM pending_step2_pushes WHERE decision_id = ?", (decision_id,))
            updated = self.get_decision(decision_id)
            if updated and step2_push_payload and new_status == "awaiting_second_confirm":
                self._upsert_step2_push_in_tx(
                    decision_id=decision_id,
                    decision_revision=int(updated.get("revision") or 1),
                    expected_status="awaiting_second_confirm",
                    title=str(step2_push_payload["title"]),
                    body=str(step2_push_payload["body"]),
                    urgent=bool(step2_push_payload.get("urgent", True)),
                    now=now,
                )
            if voice_binding_mode == "self" and updated:
                self.set_voice_preview_binding(updated)
            elif voice_binding_mode == "clear":
                self.set_voice_preview_binding(None)
            return updated

    def atomic_step2_approve_and_create_job(
        self,
        *,
        decision_id: int,
        expected_revision: int,
        channel: str,
        executor: str,
        daily_cap_key: str | None = None,
        daily_cap: int | None = None,
        voice_event_key: tuple[str, int] | None = None,
        voice_cursor: int | None = None,
        clear_voice_binding: bool = False,
        initial_state: str = "starting",
    ) -> tuple[str, dict[str, Any] | None, dict[str, Any] | None]:
        """Blockers #4, #5, #6: ONE BEGIN IMMEDIATE TX claims voice event + cursor + verifies rev/status + enforces cap(incl. 0) + approves + inserts job."""
        now = datetime.now().isoformat(timespec="seconds")
        idem_key = f"{executor}:d{decision_id}:r{expected_revision}"
        eff_init = "queued" if initial_state == "queued" else "starting"
        with self._tx():
            if not self._claim_voice_in_tx(voice_event_key, now, voice_cursor=voice_cursor):
                return "duplicate_event", None, None
            row_r = self.conn.execute("SELECT * FROM decisions WHERE id = ?", (decision_id,)).fetchone()
            if not row_r:
                return "not_found", None, None
            row = dict(row_r)
            if int(row.get("revision") or 1) != int(expected_revision):
                return "stale_revision", row, None
            if row["status"] != "awaiting_second_confirm":
                return "stale_state", row, None

            existing_job = self.conn.execute("SELECT * FROM jobs WHERE idempotency_key = ?", (idem_key,)).fetchone()
            if existing_job:
                return "duplicate_blocked", row, dict(existing_job)

            if daily_cap_key is not None and daily_cap is not None:
                used = int(self.get_kv(daily_cap_key, "0") or "0")
                # Blocker #6: DAILY_T3_CAP=0 strictly rejects ALL dispatches (never unlimited!)
                if daily_cap <= 0 or used >= daily_cap:
                    return "daily_capped", row, None

            cur = self.conn.execute(
                """
                UPDATE decisions
                SET status = 'approved', decision_channel = ?, execution_status = ?, updated_at = ?
                WHERE id = ? AND status = 'awaiting_second_confirm' AND revision = ?
                """,
                (channel, eff_init, now, decision_id, expected_revision),
            )
            if cur.rowcount != 1:
                return "conflict_retry", row, None

            has_source_record = False
            if row.get("source_ref"):
                try:
                    ref = json.loads(str(row["source_ref"]))
                    has_source_record = bool(ref.get("record_id") and int(ref.get("source_revision") or 0) > 0)
                except Exception:
                    has_source_record = False
            derived_init = "pending" if (executor == "t3_code" and has_source_record) else "not_applicable"

            jcur = self.conn.execute(
                """
                INSERT INTO jobs(
                    idempotency_key, decision_id, decision_revision, executor,
                    state, derived_state, attempts, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, 1, ?, ?)
                """,
                (idem_key, decision_id, expected_revision, executor, eff_init, derived_init, now, now),
            )
            if daily_cap_key is not None and daily_cap is not None:
                self._increment_counter(daily_cap_key, 1)
            self.conn.execute("DELETE FROM pending_step2_pushes WHERE decision_id = ?", (decision_id,))
            if clear_voice_binding:
                self.set_voice_preview_binding(None)

            updated_row = self.get_decision(decision_id)
            job = self.get_job(int(jcur.lastrowid))
            return "ok", updated_row, job

    def set_status(
        self,
        decision_id: int,
        status: str,
        channel: str,
        new_draft: str | None = None,
    ) -> dict[str, Any] | None:
        now = datetime.now().isoformat(timespec="seconds")
        if new_draft is not None:
            self.conn.execute(
                "UPDATE decisions SET status = ?, decision_channel = ?, draft_reply = ?, was_revised = 1, "
                "revision = revision + 1, updated_at = ? WHERE id = ?",
                (status, channel, new_draft[:300], now, decision_id),
            )
        else:
            self.conn.execute(
                "UPDATE decisions SET status = ?, decision_channel = ?, updated_at = ? WHERE id = ?",
                (status, channel, now, decision_id),
            )
        return self.get_decision(decision_id)

    def set_execution_result(self, decision_id: int, exec_status: str, exec_note: str = "") -> dict[str, Any] | None:
        now = datetime.now().isoformat(timespec="seconds")
        self.conn.execute(
            "UPDATE decisions SET execution_status = ?, execution_note = ?, updated_at = ? WHERE id = ?",
            (exec_status, exec_note[:300], now, decision_id),
        )
        return self.get_decision(decision_id)

    def create_job_if_absent(
        self,
        *,
        idempotency_key: str,
        decision_id: int,
        decision_revision: int,
        executor: str,
        derived_state: str = "not_applicable",
    ) -> tuple[dict[str, Any], bool]:
        now = datetime.now().isoformat(timespec="seconds")
        try:
            cur = self.conn.execute(
                """
                INSERT INTO jobs(
                    idempotency_key, decision_id, decision_revision, executor,
                    state, derived_state, attempts, created_at, updated_at
                ) VALUES (?, ?, ?, ?, 'starting', ?, 1, ?, ?)
                """,
                (idempotency_key, int(decision_id), int(decision_revision), executor, derived_state, now, now),
            )
            return self.get_job(int(cur.lastrowid)) or {}, True
        except sqlite3.IntegrityError:
            row = self.conn.execute("SELECT * FROM jobs WHERE idempotency_key = ?", (idempotency_key,)).fetchone()
            return (dict(row) if row else {}), False

    def get_job(self, job_id: int) -> dict[str, Any] | None:
        row = self.conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
        return dict(row) if row else None

    def update_job(
        self,
        job_id: int,
        *,
        state: str | None = None,
        external_ref: str | None = None,
        external_url: str | None = None,
        result_summary: str | None = None,
        error_text: str | None = None,
        callback_sent_state: str | None = None,
        attention_seq: int | None = None,
        derived_state: str | None = None,
    ) -> dict[str, Any] | None:
        now = datetime.now().isoformat(timespec="seconds")
        sets = ["updated_at = ?"]
        params: list[Any] = [now]
        if state is not None:
            sets.append("state = ?")
            params.append(state)
        if external_ref is not None:
            sets.append("external_ref = ?")
            params.append(external_ref)
        if external_url is not None:
            sets.append("external_url = ?")
            params.append(external_url)
        if result_summary is not None:
            sets.append("result_summary = ?")
            params.append(result_summary[:400])
        if error_text is not None:
            sets.append("error_text = ?")
            params.append(error_text[:400])
        if callback_sent_state is not None:
            sets.append("callback_sent_state = ?")
            params.append(callback_sent_state)
        if attention_seq is not None:
            sets.append("attention_seq = ?")
            params.append(int(attention_seq))
        if derived_state is not None:
            sets.append("derived_state = ?")
            params.append(derived_state)
        params.append(job_id)
        self.conn.execute(f"UPDATE jobs SET {', '.join(sets)} WHERE id = ?", params)
        return self.get_job(job_id)

    def conditional_update_job_state(
        self,
        job_id: int,
        *,
        expected_version: int,
        new_state: str,
        external_url: str,
        result_summary: str,
        error_text: str | None,
        attention_seq: int,
        decision_id: int,
        tid: str,
        readable_doc_title: str | None = None,
        readable_doc_text: str | None = None,
    ) -> tuple[bool, dict[str, Any] | None]:
        """Round-3 + P1-3 fix: optimistic version-locked job state update + atomic readable_doc persistence in ONE TX!"""
        now = datetime.now().isoformat(timespec="seconds")
        with self._tx():
            if error_text is not None:
                cur = self.conn.execute(
                    """
                    UPDATE jobs
                    SET state = ?, external_url = ?, result_summary = ?, error_text = ?,
                        attention_seq = ?, version = version + 1, updated_at = ?
                    WHERE id = ? AND version = ? AND state NOT IN ('done', 'failed', 'outcome_unknown')
                    """,
                    (new_state, external_url, result_summary[:400], error_text[:400], int(attention_seq), now, int(job_id), int(expected_version)),
                )
            else:
                cur = self.conn.execute(
                    """
                    UPDATE jobs
                    SET state = ?, external_url = ?, result_summary = ?,
                        attention_seq = ?, version = version + 1, updated_at = ?
                    WHERE id = ? AND version = ? AND state NOT IN ('done', 'failed', 'outcome_unknown')
                    """,
                    (new_state, external_url, result_summary[:400], int(attention_seq), now, int(job_id), int(expected_version)),
                )
            if cur.rowcount != 1:
                return False, self.get_job(job_id)
            self.conn.execute(
                "UPDATE decisions SET execution_status = ?, execution_note = ?, updated_at = ? WHERE id = ?",
                (f"t3_{new_state}", (result_summary or tid)[:280], now, int(decision_id)),
            )
            if readable_doc_title and readable_doc_text and readable_doc_text.strip():
                self._save_readable_doc_in_tx(
                    readable_doc_title,
                    readable_doc_text,
                    decision_id=int(decision_id),
                    thread_id=tid,
                    job_id=int(job_id),
                    job_version=int(expected_version) + 1,
                )
            return True, self.get_job(job_id)

    def recover_orphaned_starting_job(self, job_id: int) -> dict[str, Any] | None:
        """Blocker #5: conditional recovery (WHERE state='starting' AND external_ref='') in ONE TX so late executor success is NEVER overwritten!"""
        now = datetime.now().isoformat(timespec="seconds")
        with self._tx():
            row = self.conn.execute(
                "SELECT * FROM jobs WHERE id = ? AND state = 'starting' AND external_ref = ''",
                (int(job_id),),
            ).fetchone()
            if not row:
                return None
            cur = self.conn.execute(
                """
                UPDATE jobs
                SET state = 'outcome_unknown', error_text = 'process_interrupted_during_dispatch', updated_at = ?
                WHERE id = ? AND state = 'starting' AND external_ref = ''
                """,
                (now, int(job_id)),
            )
            if cur.rowcount != 1:
                return None
            self.conn.execute(
                """
                UPDATE decisions
                SET execution_status = 'outcome_unknown', execution_note = '派发期间进程中断，结果未知请人工核对（未自动重发）', updated_at = ?
                WHERE id = ? AND execution_status = 'starting'
                """,
                (now, int(row["decision_id"])),
            )
            return dict(row)

    def atomic_claim_job_callback(
        self,
        job_id: int,
        notify_key: str,
        *,
        expected_state: str | None = None,
        expected_version: int | None = None,
        expected_attention_seq: int | None = None,
        stale_claim_s: float = 60.0,
    ) -> str:
        """Blocker #9 + P1-2 fix: atomic per-(job_id, state, version, attention_seq) claim returning a unique claim token."""
        now_dt = datetime.now()
        now_iso = now_dt.isoformat(timespec="seconds")
        cutoff_iso = (now_dt - timedelta(seconds=stale_claim_s)).isoformat(timespec="seconds")
        claim_tok = f"{notify_key}#{secrets.token_hex(6)}"
        where = (
            "id = ? AND callback_sent_state != ? "
            "AND (callback_claiming_key = '' OR callback_claiming_at = '' OR callback_claiming_at < ?)"
        )
        params: list[Any] = [claim_tok, now_iso, now_iso, int(job_id), notify_key, cutoff_iso]
        if expected_state is not None:
            where += " AND state = ?"
            params.append(expected_state)
        if expected_version is not None:
            where += " AND version = ?"
            params.append(int(expected_version))
        if expected_attention_seq is not None:
            where += " AND attention_seq = ?"
            params.append(int(expected_attention_seq))
        with self._tx():
            cur = self.conn.execute(
                f"UPDATE jobs SET callback_claiming_key = ?, callback_claiming_at = ?, updated_at = ? WHERE {where}",
                params,
            )
            return claim_tok if cur.rowcount == 1 else ""

    def mark_job_callback_sent(
        self,
        job_id: int,
        notify_key: str,
        claim_token: str | None = None,
        *,
        expected_state: str | None = None,
        expected_version: int | None = None,
    ) -> bool:
        now = datetime.now().isoformat(timespec="seconds")
        where = "id = ? AND callback_claiming_key = ?"
        params: list[Any] = [notify_key, now, int(job_id), claim_token or notify_key]
        if expected_state is not None:
            where += " AND state = ?"
            params.append(expected_state)
        if expected_version is not None:
            where += " AND version = ?"
            params.append(int(expected_version))
        with self._tx():
            cur = self.conn.execute(
                f"UPDATE jobs SET callback_sent_state = ?, callback_claiming_key = '', callback_claiming_at = '', updated_at = ? WHERE {where}",
                params,
            )
            return cur.rowcount == 1

    def release_job_callback_claim(self, job_id: int, notify_key: str, claim_token: str | None = None) -> None:
        now = datetime.now().isoformat(timespec="seconds")
        with self._tx():
            self.conn.execute(
                """
                UPDATE jobs
                SET callback_claiming_key = '', callback_claiming_at = '', updated_at = ?
                WHERE id = ? AND callback_claiming_key = ?
                """,
                (now, int(job_id), claim_token or notify_key),
            )

    def claim_queued_job(
        self,
        job_id: int | None = None,
        *,
        max_age_s: float = 120.0,
    ) -> tuple[str, dict[str, Any] | None]:
        """Atomically claim one `queued` job -> `starting` strictly ONCE; expire stale queued jobs (>120s) without ever sending!"""
        now_dt = datetime.now()
        now_iso = now_dt.isoformat(timespec="seconds")
        with self._tx():
            if job_id is not None:
                jrow = self.conn.execute("SELECT * FROM jobs WHERE id = ? AND state = 'queued'", (int(job_id),)).fetchone()
            else:
                jrow = self.conn.execute("SELECT * FROM jobs WHERE state = 'queued' ORDER BY id ASC LIMIT 1").fetchone()
            if not jrow:
                return "empty", None
            job = dict(jrow)
            jid = int(job["id"])
            did = int(job["decision_id"])
            try:
                created_dt = datetime.fromisoformat(str(job["created_at"]))
                age_s = (now_dt - created_dt).total_seconds()
            except ValueError:
                age_s = 0.0
            if max_age_s >= 0 and age_s > max_age_s:
                cur = self.conn.execute(
                    "UPDATE jobs SET state = 'failed', error_text = 'queued_expired_before_start', version = version + 1, updated_at = ? "
                    "WHERE id = ? AND state = 'queued'",
                    (now_iso, jid),
                )
                if cur.rowcount != 1:
                    return "empty", None
                self.conn.execute(
                    "UPDATE decisions SET execution_status = 'queued_expired', execution_note = '排队超过120秒已取消未发送', updated_at = ? WHERE id = ?",
                    (now_iso, did),
                )
                if str(job.get("executor") or "") == "t3_code":
                    day = str(job.get("created_at") or now_iso)[:10]
                    self._increment_counter(f"t3_dispatch_count:{day}", -1, floor_zero=True)
                return "expired", self.get_job(jid)

            drow = self.conn.execute("SELECT * FROM decisions WHERE id = ?", (did,)).fetchone()
            if not drow or str(drow["status"]) != "approved" or int(drow["revision"] or 1) != int(job["decision_revision"] or 1):
                cur = self.conn.execute(
                    "UPDATE jobs SET state = 'failed', error_text = 'decision_state_or_revision_changed', version = version + 1, updated_at = ? "
                    "WHERE id = ? AND state = 'queued'",
                    (now_iso, jid),
                )
                if cur.rowcount != 1:
                    return "empty", None
                if str(job.get("executor") or "") == "t3_code":
                    day = str(job.get("created_at") or now_iso)[:10]
                    self._increment_counter(f"t3_dispatch_count:{day}", -1, floor_zero=True)
                return "invalidated", self.get_job(jid)

            cur = self.conn.execute(
                "UPDATE jobs SET state = 'starting', version = version + 1, updated_at = ? WHERE id = ? AND state = 'queued'",
                (now_iso, jid),
            )
            if cur.rowcount != 1:
                return "empty", None
            self.conn.execute(
                "UPDATE decisions SET execution_status = 'starting', updated_at = ? WHERE id = ? AND execution_status = 'queued'",
                (now_iso, did),
            )
            return "claimed", self.get_job(jid)

    def get_latest_active_background_job(self, *, max_age_s: float = 180.0) -> dict[str, Any] | None:
        row = self.conn.execute(
            "SELECT * FROM jobs WHERE state IN ('queued', 'starting') ORDER BY id DESC LIMIT 1"
        ).fetchone()
        if not row:
            return None
        try:
            ref_ts = str(row["updated_at"] or row["created_at"])
            if (datetime.now() - datetime.fromisoformat(ref_ts)).total_seconds() > max_age_s:
                return None
        except ValueError:
            pass
        return dict(row)

    def list_orphaned_starting_jobs(
        self,
        older_than_s: float = 90.0,
        *,
        poki_older_than_s: float | None = None,
    ) -> list[dict[str, Any]]:
        rows = self.conn.execute(
            "SELECT * FROM jobs WHERE state = 'starting' AND external_ref = '' ORDER BY id ASC"
        ).fetchall()
        now = datetime.now()
        eff_poki_timeout = poki_older_than_s if poki_older_than_s is not None else (300.0 if older_than_s >= 90.0 else older_than_s)
        out: list[dict[str, Any]] = []
        for r in rows:
            thresh = eff_poki_timeout if str(r["executor"] or "") == "poki_wechat" else older_than_s
            try:
                claimed_at = datetime.fromisoformat(str(r["updated_at"] or r["created_at"]))
                if (now - claimed_at).total_seconds() >= thresh:
                    out.append(dict(r))
            except ValueError:
                out.append(dict(r))
        return out

    def list_unnotified_recent_terminal_jobs(self, *, max_age_s: float = 3600.0) -> list[dict[str, Any]]:
        """Return recent (<=1h) terminal/outcome_unknown jobs (Poki or T3, even without external_ref) whose callback was not sent yet."""
        rows = self.conn.execute(
            """
            SELECT * FROM jobs
            WHERE state IN ('failed', 'outcome_unknown', 'done')
              AND callback_sent_state != state
              AND (executor = 'poki_wechat' OR (executor = 't3_code' AND (external_ref = '' OR state = 'outcome_unknown')))
            ORDER BY id ASC
            """
        ).fetchall()
        now = datetime.now()
        out: list[dict[str, Any]] = []
        for r in rows:
            try:
                upd = datetime.fromisoformat(str(r["updated_at"] or r["created_at"]))
                if (now - upd).total_seconds() <= max_age_s:
                    out.append(dict(r))
            except ValueError:
                pass
        return out

    def list_active_t3_jobs(self) -> list[dict[str, Any]]:
        rows = self.conn.execute(
            """
            SELECT * FROM jobs
            WHERE executor = 't3_code'
              AND external_ref != ''
              AND (
                    state IN ('running', 'waiting_input')
                 OR (state IN ('done', 'failed') AND callback_sent_state != state)
                 OR (state = 'done' AND derived_state = 'pending')
              )
            ORDER BY id ASC
            """
        ).fetchall()
        return [dict(r) for r in rows]

    def has_active_job_for_ref(self, external_ref: str) -> bool:
        ref = external_ref.strip()
        if not ref:
            return False
        row = self.conn.execute(
            "SELECT 1 FROM jobs WHERE external_ref = ? AND state IN ('queued', 'starting', 'running', 'waiting_input') LIMIT 1",
            (ref,),
        ).fetchone()
        return row is not None

    def atomic_claim_sticky_ops_thread(
        self,
        project: str,
        job_id: int,
        *,
        expected_model: str = "",
        max_age_s: float = 21600.0,
        max_turns: int = 15,
    ) -> str:
        """P1-1 fix: atomically reserve sticky Ops thread in ONE BEGIN IMMEDIATE TX so two concurrent jobs NEVER share it."""
        key = f"sticky_ops_thread:{project}"
        with self._tx():
            raw = self.get_kv(key, "")
            if not raw:
                return ""
            try:
                obj = json.loads(raw)
            except json.JSONDecodeError:
                return ""
            tid = str(obj.get("thread_id") or "").strip()
            if not tid:
                return ""
            if expected_model and str(obj.get("model_sig") or "") != expected_model:
                return ""
            turns = int(obj.get("turns") or 0)
            created_ts = float(obj.get("created_ts") or 0.0)
            if turns >= max_turns or (created_ts > 0 and (time.time() - created_ts) > max_age_s):
                return ""
            busy_jid = int(obj.get("busy_job_id") or 0)
            if busy_jid and busy_jid != int(job_id):
                busy_job = self.get_job(busy_jid)
                if busy_job and str(busy_job.get("state") or "") in ("queued", "starting", "running", "waiting_input"):
                    return ""
            if self.has_active_job_for_ref(tid):
                return ""
            obj["busy_job_id"] = int(job_id)
            obj["updated_ts"] = time.time()
            self.set_kv(key, json.dumps(obj, ensure_ascii=False))
            return tid

    def release_sticky_ops_thread(self, project: str, job_id: int) -> None:
        key = f"sticky_ops_thread:{project}"
        with self._tx():
            raw = self.get_kv(key, "")
            if not raw:
                return
            try:
                obj = json.loads(raw)
            except json.JSONDecodeError:
                return
            if int(obj.get("busy_job_id") or 0) == int(job_id):
                obj["busy_job_id"] = 0
                obj["updated_ts"] = time.time()
                self.set_kv(key, json.dumps(obj, ensure_ascii=False))

    def get_sticky_ops_thread(
        self,
        project: str,
        *,
        expected_model: str = "",
        max_age_s: float = 21600.0,
        max_turns: int = 15,
    ) -> str:
        raw = self.get_kv(f"sticky_ops_thread:{project}", "")
        if not raw:
            return ""
        try:
            obj = json.loads(raw)
        except json.JSONDecodeError:
            return ""
        tid = str(obj.get("thread_id") or "").strip()
        if not tid:
            return ""
        if expected_model and str(obj.get("model_sig") or "") != expected_model:
            return ""
        turns = int(obj.get("turns") or 0)
        created_ts = float(obj.get("created_ts") or 0.0)
        if turns >= max_turns or (created_ts > 0 and (time.time() - created_ts) > max_age_s):
            return ""
        busy_jid = int(obj.get("busy_job_id") or 0)
        if busy_jid:
            busy_job = self.get_job(busy_jid)
            if busy_job and str(busy_job.get("state") or "") in ("queued", "starting", "running", "waiting_input"):
                return ""
        if self.has_active_job_for_ref(tid):
            return ""
        return tid

    def record_sticky_ops_thread(
        self,
        project: str,
        thread_id: str,
        *,
        model_sig: str = "",
        link: str = "",
        reused: bool = False,
        busy_job_id: int = 0,
    ) -> None:
        key = f"sticky_ops_thread:{project}"
        now_ts = time.time()
        with self._tx():
            turns = 1
            created_ts = now_ts
            if reused:
                try:
                    old = json.loads(self.get_kv(key, "") or "{}")
                    if str(old.get("thread_id") or "") == thread_id:
                        turns = int(old.get("turns") or 0) + 1
                        created_ts = float(old.get("created_ts") or now_ts)
                except json.JSONDecodeError:
                    pass
            self.set_kv(
                key,
                json.dumps(
                    {
                        "thread_id": thread_id,
                        "model_sig": model_sig,
                        "link": link,
                        "turns": turns,
                        "busy_job_id": int(busy_job_id),
                        "created_ts": created_ts,
                        "updated_ts": now_ts,
                    },
                    ensure_ascii=False,
                ),
            )

    def _save_readable_doc_in_tx(
        self,
        title: str,
        text: str,
        *,
        decision_id: int | None = None,
        thread_id: str = "",
        job_id: int | None = None,
        job_version: int | None = None,
    ) -> bool:
        cleaned = text.strip()
        if not cleaned:
            return False
        if decision_id and job_id is not None and job_version is not None:
            raw_old = self.get_kv(f"readable_doc:{int(decision_id)}", "")
            if raw_old:
                try:
                    old_obj = json.loads(raw_old)
                    if int(old_obj.get("job_id") or 0) == int(job_id) and int(old_obj.get("job_version") or 0) > int(job_version):
                        return False
                except Exception:
                    pass
        payload = json.dumps(
            {
                "title": title[:60],
                "text": cleaned[:6000],
                "decision_id": int(decision_id) if decision_id else None,
                "thread_id": thread_id,
                "job_id": int(job_id) if job_id is not None else None,
                "job_version": int(job_version) if job_version is not None else None,
                "updated_at": datetime.now().isoformat(timespec="seconds"),
            },
            ensure_ascii=False,
        )
        self.set_kv("last_readable_doc", payload)
        if decision_id:
            self.set_kv(f"readable_doc:{int(decision_id)}", payload)
        return True

    def save_readable_doc(
        self,
        title: str,
        text: str,
        *,
        decision_id: int | None = None,
        thread_id: str = "",
        job_id: int | None = None,
        job_version: int | None = None,
    ) -> bool:
        with self._tx():
            return self._save_readable_doc_in_tx(
                title,
                text,
                decision_id=decision_id,
                thread_id=thread_id,
                job_id=job_id,
                job_version=job_version,
            )

    def get_readable_doc(
        self,
        decision_id: int | None = None,
        *,
        status_fetcher: Callable[..., dict[str, Any]] | None = fetch_t3_thread_status,
    ) -> dict[str, Any] | None:
        def _load_kv(k: str) -> dict[str, Any] | None:
            raw = self.get_kv(k, "")
            if not raw:
                return None
            try:
                obj = json.loads(raw)
                if isinstance(obj, dict) and str(obj.get("text") or "").strip():
                    return obj
            except json.JSONDecodeError:
                pass
            return None

        if decision_id and int(decision_id) > 0:
            did = int(decision_id)
            cached = _load_kv(f"readable_doc:{did}")
            if cached:
                return cached
            row = self.get_decision(did)
            if not row:
                return None
            jrow = self.conn.execute(
                "SELECT * FROM jobs WHERE decision_id = ? AND executor = 't3_code' AND external_ref != '' ORDER BY id DESC LIMIT 1",
                (did,),
            ).fetchone()
            if jrow and status_fetcher is not None:
                exp_run = self.get_kv(f"job_run_id:{int(jrow['id'])}", "")
                st = _call_status_fetcher(status_fetcher, str(jrow["external_ref"]), expected_run_id=exp_run)
                if st.get("unverified_run"):
                    full_txt = str(jrow["result_summary"] or st.get("summary") or "").strip()
                else:
                    full_txt = str(st.get("full_text") or st.get("summary") or jrow["result_summary"] or "").strip()
                if full_txt:
                    title = f"#{did} ({row['project']}) {str(row['summary'])[:22]}"
                    body = f"{row['summary']}\n\n{full_txt}"
                    if not st.get("unverified_run"):
                        self.save_readable_doc(title, body, decision_id=did, thread_id=str(jrow["external_ref"]))
                    return {"title": title, "text": body, "decision_id": did, "thread_id": str(jrow["external_ref"])}
            fallback_txt = f"对象：{row['target_chat']}\n项目：{row['project']}\n摘要：{row['summary']}\n\n内容：\n{row['draft_reply'] or row.get('execution_note') or ''}"
            return {"title": f"#{did} {str(row['summary'])[:24]}", "text": fallback_txt.strip(), "decision_id": did}

        cached_last = _load_kv("last_readable_doc")
        if cached_last:
            return cached_last

        # Fallback: latest completed T3 job (covers historical jobs created before readable_doc caching)
        for job in self.list_recent_jobs(limit=5):
            if str(job.get("executor") or "") == "t3_code" and str(job.get("external_ref") or ""):
                return self.get_readable_doc(int(job["decision_id"]), status_fetcher=status_fetcher)

        focused = _get_focused_row(self)
        if focused:
            return self.get_readable_doc(int(focused["id"]), status_fetcher=status_fetcher)
        return None

    def list_recent_jobs(self, limit: int = 8) -> list[dict[str, Any]]:
        rows = self.conn.execute(
            """
            SELECT j.*, d.project, d.summary AS decision_summary, d.target_chat
            FROM jobs j
            LEFT JOIN decisions d ON d.id = j.decision_id
            ORDER BY j.id DESC LIMIT ?
            """,
            (limit,),
        ).fetchall()
        return [dict(r) for r in rows]

    def reconcile_external_replies(
        self,
        resolved_chats: list[str] | set[str],
        client: Any = None,
    ) -> list[int]:
        chat_set = {str(c).strip() for c in resolved_chats if str(c).strip()}
        if not chat_set:
            return []
        closed_ids: list[int] = []
        todos_to_delete: list[str] = []
        now = datetime.now().isoformat(timespec="seconds")
        with self._tx():
            rows = self.conn.execute(
                "SELECT * FROM decisions WHERE status IN ('pending', 'awaiting_second_confirm') AND action_type = 'wechat_reply'"
            ).fetchall()
            for r in rows:
                row = dict(r)
                if str(row.get("target_chat") or "").strip() not in chat_set:
                    continue
                cur = self.conn.execute(
                    "UPDATE decisions SET status = 'resolved_externally', decision_channel = 'wechat_sync', "
                    "execution_status = 'resolved_externally', execution_note = 'replied_by_us_or_assistant', updated_at = ? "
                    "WHERE id = ? AND status IN ('pending', 'awaiting_second_confirm') AND revision = ?",
                    (now, int(row["id"]), int(row.get("revision") or 1)),
                )
                if cur.rowcount == 1:
                    closed_ids.append(int(row["id"]))
                    for col in ("glasses_todo_id", "glasses_confirm_todo_id"):
                        val = str(row.get(col) or "")
                        if val and not val.startswith(("push-", "claiming-")):
                            todos_to_delete.append(val)
        if client is not None:
            for tid in todos_to_delete:
                try:
                    client.delete_todo(tid)
                except Exception:
                    pass
        return closed_ids


    def expire_stale_decisions(
        self,
        *,
        second_confirm_ttl_minutes: int = 30,
        pending_l1_ttl_days: int = 7,
        now_dt: datetime | None = None,
    ) -> dict[str, Any]:
        """Expire stale `awaiting_second_confirm` drafts & old unacted L1 pending items atomically."""
        cur = now_dt or datetime.now()
        now_iso = cur.isoformat(timespec="seconds")
        expired_confirm2: list[int] = []
        expired_l1: list[int] = []
        todo_ids_to_clean: list[str] = []

        with self._tx():
            if second_confirm_ttl_minutes > 0:
                cutoff2 = (cur - timedelta(minutes=int(second_confirm_ttl_minutes))).isoformat(timespec="seconds")
                rows2 = self.conn.execute(
                    """
                    SELECT id, glasses_todo_id, glasses_confirm_todo_id
                    FROM decisions
                    WHERE status = 'awaiting_second_confirm' AND updated_at < ?
                    """,
                    (cutoff2,),
                ).fetchall()
                binding_raw = ""
                b_row = self.conn.execute("SELECT v FROM kv WHERE k = 'voice_preview_binding'").fetchone()
                if b_row:
                    binding_raw = str(b_row["v"] or "")
                bound_did = 0
                if binding_raw:
                    try:
                        bound_did = int((json.loads(binding_raw) or {}).get("decision_id") or 0)
                    except (ValueError, TypeError, json.JSONDecodeError):
                        bound_did = 0
                for r in rows2:
                    did = int(r["id"])
                    self.conn.execute(
                        """
                        UPDATE decisions
                        SET status = 'dismissed',
                            execution_status = 'expired_second_confirm',
                            execution_note = ?,
                            revision = revision + 1,
                            updated_at = ?
                        WHERE id = ? AND status = 'awaiting_second_confirm'
                        """,
                        (f"二次确认超过{second_confirm_ttl_minutes}分钟未确认，已自动作废", now_iso, did),
                    )
                    self.conn.execute("DELETE FROM pending_step2_pushes WHERE decision_id = ?", (did,))
                    if bound_did == did:
                        self.conn.execute("DELETE FROM kv WHERE k = 'voice_preview_binding'")
                    for col in ("glasses_todo_id", "glasses_confirm_todo_id"):
                        tid = str(r[col] or "")
                        if tid and not tid.startswith(("push-", "claiming-")):
                            todo_ids_to_clean.append(tid)
                    expired_confirm2.append(did)

            if pending_l1_ttl_days > 0:
                cutoff_l1 = (cur - timedelta(days=int(pending_l1_ttl_days))).isoformat(timespec="seconds")
                rows_l1 = self.conn.execute(
                    """
                    SELECT id, glasses_todo_id
                    FROM decisions
                    WHERE status = 'pending' AND tier = 'L1' AND updated_at < ?
                    """,
                    (cutoff_l1,),
                ).fetchall()
                for r in rows_l1:
                    did = int(r["id"])
                    self.conn.execute(
                        """
                        UPDATE decisions
                        SET status = 'dismissed',
                            execution_status = 'expired_stale_l1',
                            execution_note = ?,
                            revision = revision + 1,
                            updated_at = ?
                        WHERE id = ? AND status = 'pending' AND tier = 'L1'
                        """,
                        (f"超过{pending_l1_ttl_days}天未处理，已自动归档", now_iso, did),
                    )
                    tid = str(r["glasses_todo_id"] or "")
                    if tid and not tid.startswith(("push-", "claiming-")):
                        todo_ids_to_clean.append(tid)
                    expired_l1.append(did)

        if expired_confirm2 or expired_l1:
            log_event(
                "info",
                "hub_store",
                "expired_stale_decisions",
                meta={"expired_confirm2": len(expired_confirm2), "expired_l1": len(expired_l1)},
            )
        return {
            "expired_confirm2": expired_confirm2,
            "expired_l1": expired_l1,
            "todo_ids_to_clean": todo_ids_to_clean,
        }


class _TxAbort(Exception):
    pass


def _call_status_fetcher(
    status_fetcher: Callable[..., dict[str, Any]],
    thread_id: str,
    *,
    expected_run_id: str = "",
) -> dict[str, Any]:
    """Invoke status_fetcher passing expected_run_id when supported (keeps 1-arg test mocks compatible)."""
    try:
        sig = inspect.signature(status_fetcher)
        accepts_kw = any(
            p.kind == inspect.Parameter.VAR_KEYWORD or p.name == "expected_run_id"
            for p in sig.parameters.values()
        )
        if accepts_kw:
            return status_fetcher(thread_id, expected_run_id=expected_run_id)
    except (ValueError, TypeError):
        pass
    return status_fetcher(thread_id)


def _active_queue(store: HubStore) -> list[dict[str, Any]]:
    awaiting = store.list_awaiting_second_confirm(limit=20)
    pending = store.list_pending(limit=20, tiers=("L2", "L1"))
    return awaiting + pending


def _get_focused_row(store: HubStore) -> dict[str, Any] | None:
    queue = _active_queue(store)
    if not queue:
        return None
    fid = store.get_kv("focused_decision_id", "")
    if fid.isdigit():
        for r in queue:
            if int(r["id"]) == int(fid):
                return r
    return queue[0]
