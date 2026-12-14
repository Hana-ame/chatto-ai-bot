#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Unified long-term memory store for chatto-ai-bot (pure local SQLite + optional vector embeddings).

Zero external databases or services required (Python stdlib sqlite3 + array + math + requests):
  1. Classified memory (`kind`: rule / fact / profile / state) + TTL (`expires_at`) + provenance (`source_type`)
  2. Scope capacity guard (`scope_cap`, prevents unbounded key bloat; allows updates/deletes)
  3. Lossless message archive (`room_messages`) + deterministic summary tree (`room_summaries` + `expand_room_summary`)
  4. Hybrid semantic + lexical recall:
     - Optional OpenAI-compatible `/embeddings` client (`EmbeddingClient`) storing float32 BLOBs with
       `(embed_model, embed_dim)` identity headers directly in SQLite (pure-Python cosine similarity).
     - Automatically degrades to lexical FTS5/CJK search if embedding endpoint is unconfigured or unsupported (e.g. 404).
"""

from __future__ import annotations

from array import array
import json
import logging
import math
import os
import re
import sqlite3
import threading
import time
from typing import Any

import requests


VALID_SCOPES = ("global", "room", "user")
VALID_KINDS = ("rule", "fact", "profile", "state")
_CJK_RUN_RE = re.compile(r"[\u4e00-\u9fff]{2,}")
logger = logging.getLogger("chatto_ai_bot.memory")


def _extract_search_terms(query: str, max_terms: int = 12) -> list[str]:
    """Extract English/numeric tokens plus CJK bigrams for lexical fallback/hybrid search."""
    raw_tokens = [t.strip() for t in re.split(r"[\s,，。！？、;；:：\"'()（）【】]+", query) if t.strip()]
    terms: list[str] = []
    seen: set[str] = set()

    def _add(term: str) -> None:
        low = term.lower()
        if low and low not in seen:
            seen.add(low)
            terms.append(term)

    for tok in raw_tokens:
        if len(tok) <= 8:
            _add(tok)
        for run in _CJK_RUN_RE.findall(tok):
            if len(run) <= 4:
                _add(run)
            for i in range(len(run) - 1):
                _add(run[i : i + 2])
                if len(terms) >= max_terms:
                    return terms
        if len(terms) >= max_terms:
            return terms
    if not terms and query.strip():
        _add(query.strip())
    return terms[:max_terms]


def _pack_vector(vec: list[float]) -> bytes:
    arr = array("f", (float(x) for x in vec))
    return arr.tobytes()


def _unpack_vector(blob: bytes) -> array:
    arr = array("f")
    arr.frombytes(blob)
    return arr


def _cosine_similarity(a: list[float] | array, b: list[float] | array) -> float:
    if len(a) != len(b) or not a:
        return 0.0
    dot = 0.0
    na = 0.0
    nb = 0.0
    for x, y in zip(a, b):
        dot += x * y
        na += x * x
        nb += y * y
    if na <= 0.0 or nb <= 0.0:
        return 0.0
    return dot / (math.sqrt(na) * math.sqrt(nb))


class EmbeddingClient:
    """Thin OpenAI-compatible /embeddings client with automatic graceful disable on 404/405/501."""

    def __init__(self, base_url: str, api_key: str, model: str, timeout: float = 20.0) -> None:
        self.base_url = (base_url or "").rstrip("/")
        self.api_key = api_key or ""
        self.model = (model or "").strip()
        self.timeout = timeout
        self.disabled = not bool(self.base_url and self.model)

    def _endpoint(self) -> str:
        url = self.base_url
        if not url.endswith("/embeddings"):
            url = url.rstrip("/") + "/embeddings"
        return url

    def embed(self, text: str) -> list[float] | None:
        if self.disabled or not (text or "").strip():
            return None
        headers = {"Content-Type": "application/json"}
        if self.api_key:
            headers["Authorization"] = f"Bearer {self.api_key}"
        try:
            r = requests.post(
                self._endpoint(),
                json={"model": self.model, "input": text.strip()[:2000]},
                headers=headers,
                timeout=self.timeout,
            )
            if r.status_code in (400, 404, 405, 501):
                logger.warning(
                    "向量端点不支持 /embeddings (HTTP %s, model=%s)，自动降级为词法检索",
                    r.status_code,
                    self.model,
                )
                self.disabled = True
                return None
            r.raise_for_status()
            data = r.json()
            items = data.get("data") or []
            vec = items[0].get("embedding") if items else None
            if isinstance(vec, list) and vec:
                return [float(x) for x in vec]
            return None
        except Exception as e:
            logger.debug("向量生成失败(不阻塞主流程): %s", e)
            return None


class MemoryStore:
    def __init__(
        self,
        db_path: str,
        scope_cap: int = 40,
        embedder: EmbeddingClient | None = None,
    ) -> None:
        self.db_path = db_path
        self.scope_cap = max(5, int(scope_cap))
        self.embedder = embedder
        parent = os.path.dirname(os.path.abspath(db_path))
        if parent:
            os.makedirs(parent, exist_ok=True)
        self._lock = threading.RLock()
        self.conn = sqlite3.connect(db_path, check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL;")
        self.conn.execute("PRAGMA synchronous=NORMAL;")
        self.conn.execute("PRAGMA foreign_keys=ON;")
        self._fts_enabled = False
        self._init_schema()

    def close(self) -> None:
        with self._lock:
            self.conn.close()

    def _init_schema(self) -> None:
        with self._lock:
            self.conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS users (
                    user_id TEXT PRIMARY KEY,
                    login TEXT DEFAULT '',
                    display_name TEXT DEFAULT '',
                    aliases_json TEXT DEFAULT '[]',
                    last_seen_at REAL NOT NULL
                );

                CREATE TABLE IF NOT EXISTS rooms (
                    room_id TEXT PRIMARY KEY,
                    room_name TEXT DEFAULT '',
                    kind TEXT DEFAULT '',
                    last_seen_at REAL NOT NULL
                );

                CREATE TABLE IF NOT EXISTS room_messages (
                    event_id TEXT PRIMARY KEY,
                    room_id TEXT NOT NULL,
                    room_name TEXT DEFAULT '',
                    actor_id TEXT DEFAULT '',
                    actor_name TEXT DEFAULT '',
                    body TEXT NOT NULL,
                    is_bot INTEGER DEFAULT 0,
                    consolidated INTEGER DEFAULT 0,
                    created_at REAL NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_room_messages_room_time
                    ON room_messages(room_id, created_at DESC);

                CREATE TABLE IF NOT EXISTS room_summaries (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    room_id TEXT NOT NULL,
                    summary TEXT NOT NULL,
                    start_ts REAL NOT NULL,
                    end_ts REAL NOT NULL,
                    msg_count INTEGER NOT NULL,
                    first_event_id TEXT DEFAULT '',
                    last_event_id TEXT DEFAULT '',
                    created_at REAL NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_room_summaries_room_time
                    ON room_summaries(room_id, end_ts DESC);

                CREATE TABLE IF NOT EXISTS memories (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    scope TEXT NOT NULL CHECK(scope IN ('global', 'room', 'user')),
                    scope_id TEXT NOT NULL,
                    mem_key TEXT NOT NULL,
                    value TEXT NOT NULL,
                    kind TEXT DEFAULT 'fact',
                    tags TEXT DEFAULT '',
                    source_type TEXT DEFAULT 'stated',
                    expires_at REAL,
                    embedding BLOB,
                    embed_model TEXT DEFAULT '',
                    embed_dim INTEGER DEFAULT 0,
                    updated_by TEXT DEFAULT '',
                    source_room_id TEXT DEFAULT '',
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL,
                    UNIQUE(scope, scope_id, mem_key)
                );
                CREATE INDEX IF NOT EXISTS idx_memories_scope
                    ON memories(scope, scope_id, updated_at DESC);

                CREATE TABLE IF NOT EXISTS memory_history (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    scope TEXT NOT NULL,
                    scope_id TEXT NOT NULL,
                    mem_key TEXT NOT NULL,
                    old_value TEXT,
                    new_value TEXT,
                    action TEXT NOT NULL,
                    updated_by TEXT DEFAULT '',
                    source_room_id TEXT DEFAULT '',
                    changed_at REAL NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_memory_history_lookup
                    ON memory_history(scope, scope_id, mem_key, changed_at DESC);

                CREATE TABLE IF NOT EXISTS replied_events (
                    event_id TEXT PRIMARY KEY,
                    room_id TEXT DEFAULT '',
                    replied_at REAL NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_replied_events_time
                    ON replied_events(replied_at DESC);
                """
            )
            # Safe migrations for pre-existing memory.db
            msg_cols = {r["name"] for r in self.conn.execute("PRAGMA table_info(room_messages)").fetchall()}
            if "consolidated" not in msg_cols:
                self.conn.execute("ALTER TABLE room_messages ADD COLUMN consolidated INTEGER DEFAULT 0;")

            mem_cols = {r["name"] for r in self.conn.execute("PRAGMA table_info(memories)").fetchall()}
            for col_name, col_def in (
                ("kind", "TEXT DEFAULT 'fact'"),
                ("source_type", "TEXT DEFAULT 'stated'"),
                ("expires_at", "REAL"),
                ("embedding", "BLOB"),
                ("embed_model", "TEXT DEFAULT ''"),
                ("embed_dim", "INTEGER DEFAULT 0"),
            ):
                if col_name not in mem_cols:
                    self.conn.execute(f"ALTER TABLE memories ADD COLUMN {col_name} {col_def};")

            try:
                self.conn.execute(
                    """
                    CREATE VIRTUAL TABLE IF NOT EXISTS memories_fts USING fts5(
                        mem_key, value, tags, scope, scope_id,
                        content='memories', content_rowid='id'
                    );
                    """
                )
                self.conn.executescript(
                    """
                    CREATE TRIGGER IF NOT EXISTS memories_ai AFTER INSERT ON memories BEGIN
                        INSERT INTO memories_fts(rowid, mem_key, value, tags, scope, scope_id)
                        VALUES (new.id, new.mem_key, new.value, new.tags, new.scope, new.scope_id);
                    END;
                    CREATE TRIGGER IF NOT EXISTS memories_ad AFTER DELETE ON memories BEGIN
                        INSERT INTO memories_fts(memories_fts, rowid, mem_key, value, tags, scope, scope_id)
                        VALUES ('delete', old.id, old.mem_key, old.value, old.tags, old.scope, old.scope_id);
                    END;
                    CREATE TRIGGER IF NOT EXISTS memories_au AFTER UPDATE ON memories BEGIN
                        INSERT INTO memories_fts(memories_fts, rowid, mem_key, value, tags, scope, scope_id)
                        VALUES ('delete', old.id, old.mem_key, old.value, old.tags, old.scope, old.scope_id);
                        INSERT INTO memories_fts(rowid, mem_key, value, tags, scope, scope_id)
                        VALUES (new.id, new.mem_key, new.value, new.tags, new.scope, new.scope_id);
                    END;
                    """
                )
                self._fts_enabled = True
            except sqlite3.OperationalError:
                self._fts_enabled = False
            self.conn.commit()

    def _compute_embedding(self, text: str) -> tuple[bytes | None, str, int]:
        if not self.embedder or self.embedder.disabled:
            return None, "", 0
        vec = self.embedder.embed(text)
        if not vec:
            return None, "", 0
        return _pack_vector(vec), self.embedder.model, len(vec)

    # ---------- Entity & Message Recording ----------

    def touch_room(self, room_id: str, room_name: str = "", kind: str = "") -> None:
        if not room_id:
            return
        with self._lock:
            now = time.time()
            self.conn.execute(
                """
                INSERT INTO rooms(room_id, room_name, kind, last_seen_at)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(room_id) DO UPDATE SET
                    room_name = CASE WHEN excluded.room_name != '' THEN excluded.room_name ELSE rooms.room_name END,
                    kind = CASE WHEN excluded.kind != '' THEN excluded.kind ELSE rooms.kind END,
                    last_seen_at = excluded.last_seen_at
                """,
                (room_id, room_name or "", kind or "", now),
            )
            self.conn.commit()

    def touch_user(self, user_id: str, login: str = "", display_name: str = "") -> None:
        if not user_id:
            return
        with self._lock:
            now = time.time()
            row = self.conn.execute(
                "SELECT login, display_name, aliases_json FROM users WHERE user_id = ?",
                (user_id,),
            ).fetchone()
            aliases: list[str] = []
            if row:
                try:
                    aliases = json.loads(row["aliases_json"] or "[]")
                except json.JSONDecodeError:
                    aliases = []
                for prev in (row["login"], row["display_name"]):
                    if prev and prev not in aliases and prev not in (login, display_name):
                        aliases.append(prev)
            self.conn.execute(
                """
                INSERT INTO users(user_id, login, display_name, aliases_json, last_seen_at)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(user_id) DO UPDATE SET
                    login = CASE WHEN excluded.login != '' THEN excluded.login ELSE users.login END,
                    display_name = CASE WHEN excluded.display_name != '' THEN excluded.display_name ELSE users.display_name END,
                    aliases_json = excluded.aliases_json,
                    last_seen_at = excluded.last_seen_at
                """,
                (user_id, login or "", display_name or "", json.dumps(aliases, ensure_ascii=False), now),
            )
            self.conn.commit()

    def record_message(
        self,
        event_id: str,
        room_id: str,
        room_name: str,
        actor_id: str,
        actor_name: str,
        body: str,
        is_bot: bool = False,
        created_at: float | None = None,
        consolidated: bool = False,
    ) -> None:
        if not event_id or not room_id or not body:
            return
        with self._lock:
            ts = created_at if created_at is not None else time.time()
            self.conn.execute(
                """
                INSERT OR IGNORE INTO room_messages
                    (event_id, room_id, room_name, actor_id, actor_name, body, is_bot, consolidated, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    event_id,
                    room_id,
                    room_name or "",
                    actor_id or "",
                    actor_name or "",
                    body,
                    int(is_bot),
                    int(consolidated),
                    ts,
                ),
            )
            self.conn.commit()

    def get_recent_messages(self, room_id: str, limit: int = 15) -> list[dict[str, Any]]:
        with self._lock:
            rows = self.conn.execute(
                """
                SELECT event_id, actor_id, actor_name, body, is_bot, created_at
                FROM room_messages
                WHERE room_id = ?
                ORDER BY created_at DESC, rowid DESC
                LIMIT ?
                """,
                (room_id, max(1, min(limit, 100))),
            ).fetchall()
            return [dict(r) for r in reversed(rows)]

    def count_unconsolidated_messages(self, room_id: str) -> int:
        with self._lock:
            row = self.conn.execute(
                "SELECT COUNT(*) AS cnt FROM room_messages WHERE room_id = ? AND consolidated = 0",
                (room_id,),
            ).fetchone()
            return int(row["cnt"]) if row else 0

    def get_unconsolidated_messages(self, room_id: str, limit: int = 30) -> list[dict[str, Any]]:
        with self._lock:
            rows = self.conn.execute(
                """
                SELECT event_id, actor_id, actor_name, body, is_bot, created_at
                FROM room_messages
                WHERE room_id = ? AND consolidated = 0
                ORDER BY created_at ASC, rowid ASC
                LIMIT ?
                """,
                (room_id, max(1, min(limit, 100))),
            ).fetchall()
            return [dict(r) for r in rows]

    def mark_messages_consolidated(self, event_ids: list[str]) -> None:
        if not event_ids:
            return
        with self._lock:
            placeholders = ",".join("?" for _ in event_ids)
            self.conn.execute(
                f"UPDATE room_messages SET consolidated = 1 WHERE event_id IN ({placeholders})",
                event_ids,
            )
            self.conn.commit()

    def claim_reply_event(self, event_id: str, room_id: str = "") -> bool:
        """Atomically claim an event_id before replying. Returns True only for the first claimer."""
        eid = (event_id or "").strip()
        if not eid:
            return True
        with self._lock:
            cur = self.conn.execute(
                """
                INSERT OR IGNORE INTO replied_events (event_id, room_id, replied_at)
                VALUES (?, ?, ?)
                """,
                (eid, room_id or "", time.time()),
            )
            self.conn.commit()
            return cur.rowcount == 1

    def release_reply_event(self, event_id: str) -> None:
        """Release a claimed event_id if no reply was actually sent (e.g. empty reply or rate-limited)."""
        eid = (event_id or "").strip()
        if not eid:
            return
        with self._lock:
            self.conn.execute("DELETE FROM replied_events WHERE event_id = ?", (eid,))
            self.conn.commit()

    # ---------- Lossless Summary Map & Deterministic Expand ----------

    def add_room_summary(
        self,
        room_id: str,
        summary: str,
        messages: list[dict[str, Any]],
    ) -> int | None:
        clean = (summary or "").strip()
        if not room_id or not clean or not messages:
            return None
        start_ts = min(float(m["created_at"]) for m in messages)
        end_ts = max(float(m["created_at"]) for m in messages)
        first_eid = str(messages[0].get("event_id") or "")
        last_eid = str(messages[-1].get("event_id") or "")
        with self._lock:
            cur = self.conn.execute(
                """
                INSERT INTO room_summaries
                    (room_id, summary, start_ts, end_ts, msg_count, first_event_id, last_event_id, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (room_id, clean[:300], start_ts, end_ts, len(messages), first_eid, last_eid, time.time()),
            )
            self.conn.commit()
            return int(cur.lastrowid) if cur.lastrowid else None

    def get_room_summary_map(self, room_id: str, limit: int = 5) -> list[dict[str, Any]]:
        if not room_id:
            return []
        with self._lock:
            rows = self.conn.execute(
                """
                SELECT id, summary, start_ts, end_ts, msg_count
                FROM room_summaries
                WHERE room_id = ?
                ORDER BY end_ts DESC, id DESC
                LIMIT ?
                """,
                (room_id, max(1, min(limit, 20))),
            ).fetchall()
        out = []
        for r in reversed(rows):
            out.append(
                {
                    "summary_id": r["id"],
                    "time_range": (
                        f"{time.strftime('%m-%d %H:%M', time.localtime(r['start_ts']))}"
                        f"~{time.strftime('%H:%M', time.localtime(r['end_ts']))}"
                    ),
                    "msg_count": r["msg_count"],
                    "summary": r["summary"],
                }
            )
        return out

    def expand_room_summary(self, summary_id: int, limit: int = 30) -> dict[str, Any]:
        with self._lock:
            node = self.conn.execute(
                "SELECT id, room_id, summary, start_ts, end_ts, msg_count FROM room_summaries WHERE id = ?",
                (int(summary_id),),
            ).fetchone()
            if not node:
                return {"error": f"未找到摘要节点 S#{summary_id}"}
            rows = self.conn.execute(
                """
                SELECT event_id, actor_name, body, is_bot, created_at
                FROM room_messages
                WHERE room_id = ? AND created_at >= ? AND created_at <= ?
                ORDER BY created_at ASC, rowid ASC
                LIMIT ?
                """,
                (node["room_id"], node["start_ts"] - 0.001, node["end_ts"] + 0.001, max(1, min(limit, 50))),
            ).fetchall()
        return {
            "summary_id": node["id"],
            "summary": node["summary"],
            "msg_count": len(rows),
            "event_ids": [r["event_id"] for r in rows],
            "messages": [
                {
                    "event_id": r["event_id"],
                    "time": time.strftime("%m-%d %H:%M", time.localtime(r["created_at"])),
                    "speaker": f"{r['actor_name']}(bot)" if r["is_bot"] else r["actor_name"],
                    "body": r["body"][:300],
                }
                for r in rows
            ],
        }

    # ---------- Target Resolution ----------

    def resolve_user_id(self, target: str) -> tuple[str, str]:
        raw = (target or "").strip().lstrip("@")
        if not raw:
            return "", ""
        with self._lock:
            row = self.conn.execute(
                "SELECT user_id, login, display_name FROM users WHERE user_id = ?",
                (raw,),
            ).fetchone()
            if row:
                return row["user_id"], row["display_name"] or row["login"] or row["user_id"]

            row = self.conn.execute(
                """
                SELECT user_id, login, display_name FROM users
                WHERE lower(login) = lower(?) OR lower(display_name) = lower(?)
                ORDER BY last_seen_at DESC LIMIT 1
                """,
                (raw, raw),
            ).fetchone()
            if row:
                return row["user_id"], row["display_name"] or row["login"] or row["user_id"]

            like = f"%{raw}%"
            row = self.conn.execute(
                """
                SELECT user_id, login, display_name FROM users
                WHERE display_name LIKE ? OR login LIKE ? OR aliases_json LIKE ?
                ORDER BY last_seen_at DESC LIMIT 1
                """,
                (like, like, like),
            ).fetchone()
            if row:
                return row["user_id"], row["display_name"] or row["login"] or row["user_id"]

            return f"name:{raw.lower()}", raw

    def resolve_room_id(self, target: str) -> tuple[str, str]:
        raw = (target or "").strip()
        if not raw:
            return "", ""
        with self._lock:
            row = self.conn.execute(
                "SELECT room_id, room_name FROM rooms WHERE room_id = ?",
                (raw,),
            ).fetchone()
            if row:
                return row["room_id"], row["room_name"] or row["room_id"]
            row = self.conn.execute(
                """
                SELECT room_id, room_name FROM rooms
                WHERE lower(room_name) = lower(?) OR room_name LIKE ?
                ORDER BY last_seen_at DESC LIMIT 1
                """,
                (raw, f"%{raw}%"),
            ).fetchone()
            if row:
                return row["room_id"], row["room_name"] or row["room_id"]
            return raw, raw

    def _normalize_scope(
        self,
        scope: str,
        target: str | None,
        current_room_id: str,
        current_user_id: str,
    ) -> tuple[str, str, str]:
        sc = (scope or "").strip().lower()
        if sc not in VALID_SCOPES:
            raise ValueError(f"无效 scope: {scope}，可选: global / room / user")
        if sc == "global":
            return "global", "global", "全局事实"
        if sc == "room":
            if target:
                rid, rname = self.resolve_room_id(target)
                return "room", rid, f"房间:{rname}"
            return "room", current_room_id, f"当前房间({current_room_id})"
        if target:
            uid, uname = self.resolve_user_id(target)
            return "user", uid, f"用户:{uname}"
        return "user", current_user_id, f"当前用户({current_user_id})"

    # ---------- Differentiated Recall Callback ----------

    def _find_mentioned_user_ids(self, text: str, exclude_user_id: str = "", limit: int = 4) -> list[str]:
        if not text:
            return []
        low_text = text.lower()
        with self._lock:
            rows = self.conn.execute(
                "SELECT user_id, login, display_name, aliases_json FROM users ORDER BY last_seen_at DESC LIMIT 200"
            ).fetchall()
        matched: list[str] = []
        for r in rows:
            uid = r["user_id"]
            if not uid or uid == exclude_user_id or uid in matched:
                continue
            candidates = [r["display_name"] or "", r["login"] or ""]
            try:
                candidates.extend(json.loads(r["aliases_json"] or "[]"))
            except json.JSONDecodeError:
                pass
            if any(c and len(c.strip()) >= 2 and c.strip().lower() in low_text for c in candidates):
                matched.append(uid)
                if len(matched) >= limit:
                    break
        return matched

    def recall_for_turn(
        self,
        room_id: str,
        user_id: str,
        query: str,
        recent_messages: list[dict[str, Any]] | None = None,
        room_limit: int = 8,
        user_limit: int = 8,
        global_limit: int = 8,
    ) -> dict[str, Any]:
        global_all = self.get_memories("global", room_id, user_id, limit=30)
        room_all = self.get_memories("room", room_id, user_id, limit=30) if room_id else []

        pinned_rules = [m for m in global_all if m["kind"] == "rule"] + [m for m in room_all if m["kind"] == "rule"]
        room_mems = [m for m in room_all if m["kind"] != "rule"][:room_limit]
        user_mems = self.get_memories("user", room_id, user_id, limit=user_limit) if user_id else []

        recent_text = "\n".join(m.get("body", "") for m in (recent_messages or [])[-6:])
        combined_text = f"{query}\n{recent_text}".strip()
        other_user_ids = self._find_mentioned_user_ids(combined_text, exclude_user_id=user_id, limit=4)
        for m in reversed(recent_messages or []):
            aid = m.get("actor_id") or ""
            if aid and aid != user_id and not m.get("is_bot") and aid not in other_user_ids:
                other_user_ids.append(aid)
                if len(other_user_ids) >= 4:
                    break

        mentioned_mems: list[dict[str, Any]] = []
        for uid in other_user_ids:
            mentioned_mems.extend(self.get_memories("user", room_id, user_id, target=uid, limit=4))

        # Hybrid semantic + lexical recall for global facts (topped up with recent global facts)
        global_mems: list[dict[str, Any]] = []
        seen_global_keys: set[str] = {r["key"] for r in pinned_rules if r["scope"] == "global"}
        if combined_text:
            hits = self.search_unified(
                combined_text, room_id, user_id, scope="global", limit=global_limit
            ).get("memories") or []
            for h in hits:
                if h["key"] not in seen_global_keys:
                    global_mems.append(h)
                    seen_global_keys.add(h["key"])
        if len(global_mems) < global_limit:
            for g in global_all:
                if g["key"] not in seen_global_keys:
                    global_mems.append(g)
                    seen_global_keys.add(g["key"])
                    if len(global_mems) >= global_limit:
                        break

        summary_map = self.get_room_summary_map(room_id, limit=5)

        return {
            "pinned_rules": pinned_rules,
            "room_memories": room_mems,
            "speaker_memories": user_mems,
            "mentioned_user_memories": mentioned_mems,
            "global_facts": global_mems,
            "summary_map": summary_map,
        }

    def build_l0_index(
        self,
        room_id: str,
        user_id: str,
        max_keys_per_scope: int = 25,
    ) -> dict[str, list[str]]:
        now = time.time()
        with self._lock:
            def _keys(sc: str, sid: str) -> list[str]:
                rows = self.conn.execute(
                    """
                    SELECT mem_key FROM memories
                    WHERE scope = ? AND scope_id = ?
                      AND (expires_at IS NULL OR expires_at > ?)
                    ORDER BY updated_at DESC
                    LIMIT ?
                    """,
                    (sc, sid, now, max_keys_per_scope),
                ).fetchall()
                return [r["mem_key"] for r in rows]

            return {
                "global_fact_keys": _keys("global", "global"),
                "room_memory_keys": _keys("room", room_id) if room_id else [],
                "speaker_memory_keys": _keys("user", user_id) if user_id else [],
            }

    # ---------- Unified CRUD with Capacity Guard, TTL & Embedding ----------

    def upsert_memory(
        self,
        scope: str,
        key: str,
        value: str,
        current_room_id: str,
        current_user_id: str,
        updated_by: str = "",
        target: str | None = None,
        tags: str = "",
        kind: str = "fact",
        ttl_hours: float | None = None,
        source_type: str = "stated",
    ) -> dict[str, Any]:
        sc, sid, label = self._normalize_scope(scope, target, current_room_id, current_user_id)
        clean_key = (key or "").strip()
        clean_val = (value or "").strip()
        if not clean_key or not clean_val:
            raise ValueError("key 和 value 均不能为空")

        clean_kind = (kind or "fact").strip().lower()
        if clean_kind not in VALID_KINDS:
            clean_kind = "fact"
        clean_src = "inferred" if (source_type or "").strip().lower() == "inferred" else "stated"

        now = time.time()
        expires_at: float | None = None
        if ttl_hours is not None:
            try:
                hrs = float(ttl_hours)
                if hrs > 0:
                    expires_at = now + hrs * 3600.0
            except (TypeError, ValueError):
                expires_at = None

        # Compute embedding outside SQLite lock so network I/O never stalls reads/writes
        embed_text = f"[{sc}:{label}] {clean_key}: {clean_val}"
        if tags:
            embed_text += f" ({tags})"
        emb_blob, emb_model, emb_dim = self._compute_embedding(embed_text)

        with self._lock:
            existing = self.conn.execute(
                "SELECT value, kind, expires_at FROM memories WHERE scope = ? AND scope_id = ? AND mem_key = ?",
                (sc, sid, clean_key),
            ).fetchone()
            old_val = existing["value"] if existing else None

            if existing is None:
                active_cnt = self.conn.execute(
                    """
                    SELECT COUNT(*) AS cnt FROM memories
                    WHERE scope = ? AND scope_id = ?
                      AND (expires_at IS NULL OR expires_at > ?)
                    """,
                    (sc, sid, now),
                ).fetchone()["cnt"]
                if active_cnt >= self.scope_cap:
                    return {
                        "status": "capacity_exceeded",
                        "scope": sc,
                        "scope_id": sid,
                        "target_label": label,
                        "key": clean_key,
                        "active_count": active_cnt,
                        "scope_cap": self.scope_cap,
                        "hint": f"该作用域已达上限({self.scope_cap}条)，请先更新/合并已有键或删除过时键。",
                    }

            if (
                existing is not None
                and old_val == clean_val
                and existing["kind"] == clean_kind
                and expires_at is None
            ):
                return {
                    "status": "unchanged",
                    "scope": sc,
                    "scope_id": sid,
                    "target_label": label,
                    "key": clean_key,
                    "kind": clean_kind,
                    "old_value": old_val,
                    "value": clean_val,
                }

            self.conn.execute(
                """
                INSERT INTO memories
                    (scope, scope_id, mem_key, value, kind, tags, source_type, expires_at,
                     embedding, embed_model, embed_dim,
                     updated_by, source_room_id, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(scope, scope_id, mem_key) DO UPDATE SET
                    value = excluded.value,
                    kind = excluded.kind,
                    tags = CASE WHEN excluded.tags != '' THEN excluded.tags ELSE memories.tags END,
                    source_type = excluded.source_type,
                    expires_at = excluded.expires_at,
                    embedding = CASE WHEN excluded.embedding IS NOT NULL THEN excluded.embedding ELSE memories.embedding END,
                    embed_model = CASE WHEN excluded.embed_model != '' THEN excluded.embed_model ELSE memories.embed_model END,
                    embed_dim = CASE WHEN excluded.embed_dim > 0 THEN excluded.embed_dim ELSE memories.embed_dim END,
                    updated_by = excluded.updated_by,
                    source_room_id = excluded.source_room_id,
                    updated_at = excluded.updated_at
                """,
                (
                    sc, sid, clean_key, clean_val, clean_kind, (tags or "").strip(),
                    clean_src, expires_at, emb_blob, emb_model, emb_dim,
                    updated_by, current_room_id, now, now,
                ),
            )
            self.conn.execute(
                """
                INSERT INTO memory_history
                    (scope, scope_id, mem_key, old_value, new_value, action, updated_by, source_room_id, changed_at)
                VALUES (?, ?, ?, ?, ?, 'upsert', ?, ?, ?)
                """,
                (sc, sid, clean_key, old_val, clean_val, updated_by, current_room_id, now),
            )
            self.conn.commit()
            return {
                "status": "updated" if old_val is not None else "created",
                "scope": sc,
                "scope_id": sid,
                "target_label": label,
                "key": clean_key,
                "kind": clean_kind,
                "expires_at": expires_at,
                "embedded": bool(emb_dim > 0),
                "old_value": old_val,
                "value": clean_val,
            }

    def delete_memory(
        self,
        scope: str,
        key: str,
        current_room_id: str,
        current_user_id: str,
        updated_by: str = "",
        target: str | None = None,
    ) -> dict[str, Any]:
        sc, sid, label = self._normalize_scope(scope, target, current_room_id, current_user_id)
        clean_key = (key or "").strip()
        with self._lock:
            existing = self.conn.execute(
                "SELECT value FROM memories WHERE scope = ? AND scope_id = ? AND mem_key = ?",
                (sc, sid, clean_key),
            ).fetchone()
            if not existing:
                return {"status": "not_found", "scope": sc, "scope_id": sid, "key": clean_key}

            now = time.time()
            self.conn.execute(
                "DELETE FROM memories WHERE scope = ? AND scope_id = ? AND mem_key = ?",
                (sc, sid, clean_key),
            )
            self.conn.execute(
                """
                INSERT INTO memory_history
                    (scope, scope_id, mem_key, old_value, new_value, action, updated_by, source_room_id, changed_at)
                VALUES (?, ?, ?, ?, NULL, 'delete', ?, ?, ?)
                """,
                (sc, sid, clean_key, existing["value"], updated_by, current_room_id, now),
            )
            self.conn.commit()
            return {
                "status": "deleted",
                "scope": sc,
                "scope_id": sid,
                "target_label": label,
                "key": clean_key,
                "old_value": existing["value"],
            }

    def apply_memory_operations(
        self,
        ops: list[dict[str, Any]],
        current_room_id: str,
        current_user_id: str,
        default_updated_by: str = "auto",
    ) -> list[dict[str, Any]]:
        results: list[dict[str, Any]] = []
        for op in ops:
            if not isinstance(op, dict):
                continue
            action = str(op.get("action") or "upsert").strip().lower()
            scope = str(op.get("scope") or "").strip().lower()
            key = str(op.get("key") or "").strip()
            target = op.get("target")
            if isinstance(target, str):
                target = target.strip() or None
            if scope not in VALID_SCOPES or not key:
                continue
            try:
                if action == "delete":
                    results.append(
                        self.delete_memory(
                            scope=scope,
                            key=key,
                            current_room_id=current_room_id,
                            current_user_id=current_user_id,
                            updated_by=str(op.get("updated_by") or default_updated_by),
                            target=target,
                        )
                    )
                else:
                    value = str(op.get("value") or "").strip()
                    if not value:
                        continue
                    results.append(
                        self.upsert_memory(
                            scope=scope,
                            key=key,
                            value=value,
                            current_room_id=current_room_id,
                            current_user_id=current_user_id,
                            updated_by=str(op.get("updated_by") or default_updated_by),
                            target=target,
                            tags=str(op.get("tags") or ""),
                            kind=str(op.get("kind") or ("profile" if scope == "user" else "fact")),
                            ttl_hours=op.get("ttl_hours"),
                            source_type=str(op.get("source_type") or "stated"),
                        )
                    )
            except Exception as e:
                results.append({"status": "error", "scope": scope, "key": key, "error": str(e)})
        return results

    def get_memories(
        self,
        scope: str,
        current_room_id: str,
        current_user_id: str,
        target: str | None = None,
        keys: list[str] | None = None,
        limit: int = 30,
        include_expired: bool = False,
    ) -> list[dict[str, Any]]:
        sc, sid, _ = self._normalize_scope(scope, target, current_room_id, current_user_id)
        now = time.time()
        exp_clause = "" if include_expired else " AND (expires_at IS NULL OR expires_at > ?)"
        with self._lock:
            if keys:
                placeholders = ",".join("?" for _ in keys)
                params: list[Any] = [sc, sid, *[k.strip() for k in keys]]
                if not include_expired:
                    params.append(now)
                rows = self.conn.execute(
                    f"""
                    SELECT scope, scope_id, mem_key, value, kind, tags, source_type, expires_at, updated_by, updated_at
                    FROM memories
                    WHERE scope = ? AND scope_id = ? AND mem_key IN ({placeholders}){exp_clause}
                    ORDER BY updated_at DESC
                    """,
                    params,
                ).fetchall()
            else:
                params = [sc, sid]
                if not include_expired:
                    params.append(now)
                params.append(max(1, min(limit, 100)))
                rows = self.conn.execute(
                    f"""
                    SELECT scope, scope_id, mem_key, value, kind, tags, source_type, expires_at, updated_by, updated_at
                    FROM memories
                    WHERE scope = ? AND scope_id = ?{exp_clause}
                    ORDER BY CASE WHEN kind = 'rule' THEN 0 ELSE 1 END, updated_at DESC
                    LIMIT ?
                    """,
                    params,
                ).fetchall()
            return [self._format_memory_row(dict(r)) for r in rows]

    def get_history(
        self,
        scope: str,
        key: str,
        current_room_id: str,
        current_user_id: str,
        target: str | None = None,
        limit: int = 5,
    ) -> list[dict[str, Any]]:
        sc, sid, _ = self._normalize_scope(scope, target, current_room_id, current_user_id)
        with self._lock:
            rows = self.conn.execute(
                """
                SELECT scope, scope_id, mem_key, old_value, new_value, action, updated_by, changed_at
                FROM memory_history
                WHERE scope = ? AND scope_id = ? AND mem_key = ?
                ORDER BY changed_at DESC
                LIMIT ?
                """,
                (sc, sid, (key or "").strip(), max(1, min(limit, 20))),
            ).fetchall()
            out = []
            for r in rows:
                d = dict(r)
                d["changed_at_iso"] = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(d["changed_at"]))
                out.append(d)
            return out

    def search_unified(
        self,
        query: str,
        current_room_id: str,
        current_user_id: str,
        scope: str = "all",
        target: str | None = None,
        include_messages: bool = False,
        include_expired: bool = False,
        limit: int = 10,
        min_semantic_score: float = 0.25,
    ) -> dict[str, Any]:
        """Hybrid vector semantic + lexical search across global, room, user, and optional chat logs."""
        q = (query or "").strip()
        sc = (scope or "all").strip().lower()
        lim = max(1, min(limit, 30))
        now = time.time()

        where_clauses: list[str] = []
        params: list[Any] = []
        if not include_expired:
            where_clauses.append("(m.expires_at IS NULL OR m.expires_at > ?)")
            params.append(now)
        if sc in VALID_SCOPES:
            norm_sc, norm_sid, _ = self._normalize_scope(sc, target, current_room_id, current_user_id)
            where_clauses.append("m.scope = ? AND m.scope_id = ?")
            params.extend([norm_sc, norm_sid])
        elif target:
            uid, _ = self.resolve_user_id(target)
            rid, _ = self.resolve_room_id(target)
            where_clauses.append(
                "((m.scope = 'user' AND m.scope_id = ?) OR (m.scope = 'room' AND m.scope_id = ?) OR m.scope = 'global')"
            )
            params.extend([uid, rid])

        # Compute query embedding outside lock if embedder is active
        q_vec: list[float] | None = None
        q_model = ""
        if q and self.embedder and not self.embedder.disabled:
            q_vec = self.embedder.embed(q)
            q_model = self.embedder.model if q_vec else ""

        scored: dict[tuple[str, str, str], tuple[float, dict[str, Any]]] = {}
        terms = _extract_search_terms(q)

        with self._lock:
            # 1) Pure semantic vector scan over SQLite BLOBs matching (embed_model, embed_dim)
            if q_vec:
                vec_clauses = list(where_clauses) + ["m.embedding IS NOT NULL", "m.embed_model = ?", "m.embed_dim = ?"]
                vec_params = list(params) + [q_model, len(q_vec)]
                vec_sql = f"""
                    SELECT m.scope, m.scope_id, m.mem_key, m.value, m.kind, m.tags,
                           m.source_type, m.expires_at, m.embedding, m.updated_by, m.updated_at
                    FROM memories m
                    WHERE {' AND '.join(vec_clauses)}
                """
                for r in self.conn.execute(vec_sql, vec_params).fetchall():
                    sim = _cosine_similarity(q_vec, _unpack_vector(r["embedding"]))
                    if sim >= min_semantic_score:
                        item = self._format_memory_row(dict(r))
                        item["semantic_score"] = round(sim, 4)
                        sig = (item["scope"], item["scope_id"], item["key"])
                        scored[sig] = (sim * 2.0, item)

            # 2) Lexical FTS5 boost/fallback
            if q and self._fts_enabled and terms:
                fts_query = " OR ".join(f'"{t.replace(chr(34), "")}"' for t in terms[:8])
                if fts_query:
                    sql = """
                        SELECT m.scope, m.scope_id, m.mem_key, m.value, m.kind, m.tags,
                               m.source_type, m.expires_at, m.updated_by, m.updated_at
                        FROM memories_fts f
                        JOIN memories m ON m.id = f.rowid
                        WHERE memories_fts MATCH ?
                    """
                    q_params: list[Any] = [fts_query]
                    if where_clauses:
                        sql += " AND " + " AND ".join(where_clauses)
                        q_params.extend(params)
                    sql += " ORDER BY bm25(memories_fts), m.updated_at DESC LIMIT ?"
                    q_params.append(lim)
                    try:
                        for r in self.conn.execute(sql, q_params).fetchall():
                            item = self._format_memory_row(dict(r))
                            sig = (item["scope"], item["scope_id"], item["key"])
                            prev_score = scored[sig][0] if sig in scored else 0.0
                            scored[sig] = (prev_score + 0.8, scored[sig][1] if sig in scored else item)
                    except sqlite3.OperationalError:
                        pass

            # 3) Lexical LIKE supplement (CJK substrings & owner name)
            if terms:
                like_expr = " OR ".join(
                    "(m.mem_key LIKE ? OR m.value LIKE ? OR m.tags LIKE ? OR u.display_name LIKE ? OR r.room_name LIKE ?)"
                    for _ in terms
                )
                like_params: list[Any] = []
                for t in terms:
                    pat = f"%{t}%"
                    like_params.extend([pat, pat, pat, pat, pat])
                sql = f"""
                    SELECT m.scope, m.scope_id, m.mem_key, m.value, m.kind, m.tags,
                           m.source_type, m.expires_at, m.updated_by, m.updated_at
                    FROM memories m
                    LEFT JOIN users u ON m.scope = 'user' AND m.scope_id = u.user_id
                    LEFT JOIN rooms r ON m.scope = 'room' AND m.scope_id = r.room_id
                    WHERE ({like_expr})
                """
                if where_clauses:
                    sql += " AND " + " AND ".join(where_clauses)
                    like_params.extend(params)
                sql += " ORDER BY m.updated_at DESC LIMIT ?"
                like_params.append(lim)
                for r in self.conn.execute(sql, like_params).fetchall():
                    item = self._format_memory_row(dict(r))
                    sig = (item["scope"], item["scope_id"], item["key"])
                    prev_score = scored[sig][0] if sig in scored else 0.0
                    scored[sig] = (prev_score + 0.5, scored[sig][1] if sig in scored else item)

            # Rank by fused score (semantic + lexical) + gentle scope relevance tie-breaker
            ranked: list[tuple[float, float, dict[str, Any]]] = []
            for base_score, item in scored.values():
                scope_bonus = 0.0
                if sc == "all" and not target:
                    if item["scope"] == "global":
                        scope_bonus = 0.15
                    elif (item["scope"] == "room" and item["scope_id"] == current_room_id) or (
                        item["scope"] == "user" and item["scope_id"] == current_user_id
                    ):
                        scope_bonus = 0.10
                ranked.append((base_score + scope_bonus, item["updated_at"], item))
            ranked.sort(key=lambda x: (x[0], x[1]), reverse=True)
            mem_rows = [x[2] for x in ranked[:lim]]

            result: dict[str, Any] = {
                "memories": mem_rows,
                "retrieval_mode": "hybrid_vector" if q_vec else "lexical",
            }

            if include_messages and terms:
                msg_like = " OR ".join("body LIKE ?" for _ in terms[:6])
                msg_sql = f"""
                    SELECT room_id, room_name, actor_name, body, created_at
                    FROM room_messages
                    WHERE ({msg_like})
                """
                msg_params: list[Any] = [f"%{t}%" for t in terms[:6]]
                if sc == "room":
                    _, norm_rid, _ = self._normalize_scope("room", target, current_room_id, current_user_id)
                    msg_sql += " AND room_id = ?"
                    msg_params.append(norm_rid)
                elif sc == "user":
                    _, norm_uid, _ = self._normalize_scope("user", target, current_room_id, current_user_id)
                    msg_sql += " AND actor_id = ?"
                    msg_params.append(norm_uid)
                msg_sql += " ORDER BY created_at DESC LIMIT ?"
                msg_params.append(min(lim, 8))
                msg_rows = self.conn.execute(msg_sql, msg_params).fetchall()
                result["messages"] = [
                    {
                        "room": r["room_name"] or r["room_id"],
                        "speaker": r["actor_name"],
                        "body": r["body"][:200],
                        "time": time.strftime("%Y-%m-%d %H:%M", time.localtime(r["created_at"])),
                    }
                    for r in msg_rows
                ]

        return result

    def _format_memory_row(self, row: dict[str, Any]) -> dict[str, Any]:
        scope = row["scope"]
        sid = row["scope_id"]
        owner_label = "全局"
        if scope == "user":
            u = self.conn.execute(
                "SELECT display_name, login FROM users WHERE user_id = ?", (sid,)
            ).fetchone()
            owner_label = (u["display_name"] or u["login"]) if u else sid
        elif scope == "room":
            rm = self.conn.execute(
                "SELECT room_name FROM rooms WHERE room_id = ?", (sid,)
            ).fetchone()
            owner_label = (rm["room_name"] or sid) if rm else sid
        return {
            "scope": scope,
            "scope_id": sid,
            "owner": owner_label,
            "key": row["mem_key"],
            "value": row["value"],
            "kind": row.get("kind") or "fact",
            "source_type": row.get("source_type") or "stated",
            "expires_at": row.get("expires_at"),
            "tags": row.get("tags") or "",
            "updated_by": row.get("updated_by") or "",
            "updated_at": row["updated_at"],
            "updated_at_iso": time.strftime("%Y-%m-%d %H:%M", time.localtime(row["updated_at"])),
        }


# ---------- OpenAI Tool Definitions & Dispatcher ----------

MEMORY_TOOLS: list[dict[str, Any]] = [
    {
        "type": "function",
        "function": {
            "name": "memory_search",
            "description": (
                "按需深度联合检索长期记忆（支持向量语义 + 关键词混合召回，覆盖 global/room/user 及更早聊天记录）。"
                "当默认已召回的记忆不够用、需要查更早消息或其它房间/人物时调用。"
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "query": {"type": "string", "description": "搜索语义描述或关键词"},
                    "scope": {"type": "string", "enum": ["all", "global", "room", "user"]},
                    "target": {"type": "string", "description": "可选：指定用户名/昵称或房间名/ID"},
                    "include_messages": {"type": "boolean", "description": "是否同时检索更早的聊天消息原文，默认 false"},
                    "include_expired": {"type": "boolean", "description": "是否包含已过期的临时状态，默认 false"},
                    "limit": {"type": "integer", "description": "返回条数上限，默认 8"},
                },
                "required": ["query"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "memory_expand",
            "description": "根据提示词中[历史对话回溯地图]里的 summary_id（如 S#3 的 3），确定性展开对应的原始群聊记录。",
            "parameters": {
                "type": "object",
                "properties": {
                    "summary_id": {"type": "integer", "description": "摘要节点编号，如 3"},
                    "limit": {"type": "integer", "description": "最多返回原消息条数，默认 30"},
                },
                "required": ["summary_id"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "memory_get",
            "description": "按需读取某个范围（全局事实 / 房间 / 某人）的全部或指定键的长期记忆。",
            "parameters": {
                "type": "object",
                "properties": {
                    "scope": {"type": "string", "enum": ["global", "room", "user"]},
                    "target": {"type": "string", "description": "可选：用户昵称/ID 或房间名/ID"},
                    "keys": {
                        "type": "array",
                        "items": {"type": "string"},
                        "description": "可选：只读取指定键列表；留空返回最近更新的记忆",
                    },
                },
                "required": ["scope"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "memory_upsert",
            "description": "立即新增或覆盖更新一条长期记忆/事实/规则/临时状态（自动保留变更历史）。",
            "parameters": {
                "type": "object",
                "properties": {
                    "scope": {"type": "string", "enum": ["global", "room", "user"]},
                    "kind": {"type": "string", "enum": ["rule", "fact", "profile", "state"]},
                    "key": {"type": "string", "description": "简短稳定的键名"},
                    "value": {"type": "string", "description": "最新内容"},
                    "target": {"type": "string", "description": "可选：更新他人或其它房间时填写昵称/ID"},
                    "ttl_hours": {"type": "number", "description": "可选：仅临时状态(state)设置几小时后过期"},
                    "tags": {"type": "string", "description": "可选：逗号分隔的检索标签"},
                },
                "required": ["scope", "key", "value"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "memory_delete",
            "description": "删除一条已失效或错误的长期记忆/事实（会记入变更历史）。",
            "parameters": {
                "type": "object",
                "properties": {
                    "scope": {"type": "string", "enum": ["global", "room", "user"]},
                    "key": {"type": "string", "description": "要删除的记忆键名"},
                    "target": {"type": "string", "description": "可选：用户昵称/ID 或房间名/ID"},
                },
                "required": ["scope", "key"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "memory_history",
            "description": "查询某条事实或记忆的历史变更记录（用于回答“之前是什么/什么时候改的”）。",
            "parameters": {
                "type": "object",
                "properties": {
                    "scope": {"type": "string", "enum": ["global", "room", "user"]},
                    "key": {"type": "string", "description": "记忆键名"},
                    "target": {"type": "string", "description": "可选：用户昵称/ID 或房间名/ID"},
                    "limit": {"type": "integer", "description": "最多返回几条历史，默认 5"},
                },
                "required": ["scope", "key"],
            },
        },
    },
]


def dispatch_memory_tool(
    store: MemoryStore,
    name: str,
    arguments: dict[str, Any],
    current_room_id: str,
    current_user_id: str,
    current_user_name: str,
) -> dict[str, Any]:
    try:
        if name == "memory_search":
            return store.search_unified(
                query=str(arguments.get("query") or ""),
                current_room_id=current_room_id,
                current_user_id=current_user_id,
                scope=str(arguments.get("scope") or "all"),
                target=arguments.get("target"),
                include_messages=bool(arguments.get("include_messages", False)),
                include_expired=bool(arguments.get("include_expired", False)),
                limit=int(arguments.get("limit") or 8),
            )
        if name == "memory_expand":
            return store.expand_room_summary(
                summary_id=int(arguments.get("summary_id") or 0),
                limit=int(arguments.get("limit") or 30),
            )
        if name == "memory_get":
            return {
                "memories": store.get_memories(
                    scope=str(arguments.get("scope") or "global"),
                    current_room_id=current_room_id,
                    current_user_id=current_user_id,
                    target=arguments.get("target"),
                    keys=arguments.get("keys"),
                )
            }
        if name == "memory_upsert":
            return store.upsert_memory(
                scope=str(arguments.get("scope") or "global"),
                key=str(arguments.get("key") or ""),
                value=str(arguments.get("value") or ""),
                current_room_id=current_room_id,
                current_user_id=current_user_id,
                updated_by=current_user_name,
                target=arguments.get("target"),
                tags=str(arguments.get("tags") or ""),
                kind=str(arguments.get("kind") or "fact"),
                ttl_hours=arguments.get("ttl_hours"),
            )
        if name == "memory_delete":
            return store.delete_memory(
                scope=str(arguments.get("scope") or "global"),
                key=str(arguments.get("key") or ""),
                current_room_id=current_room_id,
                current_user_id=current_user_id,
                updated_by=current_user_name,
                target=arguments.get("target"),
            )
        if name == "memory_history":
            return {
                "history": store.get_history(
                    scope=str(arguments.get("scope") or "global"),
                    key=str(arguments.get("key") or ""),
                    current_room_id=current_room_id,
                    current_user_id=current_user_id,
                    target=arguments.get("target"),
                    limit=int(arguments.get("limit") or 5),
                )
            }
        return {"error": f"未知工具: {name}"}
    except Exception as e:
        return {"error": str(e)}
