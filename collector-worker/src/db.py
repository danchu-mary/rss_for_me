"""Idempotent SQLite storage layer for collector-worker (server.db)."""

from __future__ import annotations

import os
import sqlite3
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator

from src.normalizer import NormalizedItem

SCHEMA_VERSION = 1

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS sources (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    type TEXT NOT NULL CHECK (type IN ('rss', 'youtube', 'reddit', 'x_bridge')),
    name TEXT NOT NULL,
    url TEXT NOT NULL UNIQUE,
    etag TEXT,
    last_modified TEXT,
    poll_interval_sec INTEGER NOT NULL DEFAULT 900,
    last_polled_at INTEGER,
    error_count INTEGER NOT NULL DEFAULT 0,
    last_error TEXT,
    enabled INTEGER NOT NULL DEFAULT 1
);

CREATE TABLE IF NOT EXISTS items (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    source_id INTEGER NOT NULL REFERENCES sources(id),
    guid_hash TEXT NOT NULL UNIQUE,
    canonical_url TEXT NOT NULL,
    title TEXT NOT NULL,
    author TEXT,
    summary TEXT,
    media_url TEXT,
    published_at INTEGER NOT NULL,
    fetched_at INTEGER NOT NULL,
    meta_json TEXT
);

CREATE INDEX IF NOT EXISTS idx_items_fetched ON items(fetched_at);
CREATE INDEX IF NOT EXISTS idx_items_fetched_id ON items(fetched_at, id);
CREATE INDEX IF NOT EXISTS idx_items_source_id ON items(source_id);
"""


class DuplicateSourceError(Exception):
    """Raised when attempting to register a source with an already existing URL."""


class SourceNotFoundError(Exception):
    """Raised when a requested source ID does not exist."""


class Database:
    """Lightweight SQLite wrapper tuned for Wispbyte (512MB RAM / 1GB disk)."""

    def __init__(self, db_path: Path | str) -> None:
        self.db_path = Path(db_path)

    @contextmanager
    def connect(self) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(str(self.db_path), timeout=10.0)
        conn.row_factory = sqlite3.Row
        try:
            conn.execute("PRAGMA foreign_keys = ON;")
            conn.execute("PRAGMA busy_timeout = 5000;")
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def init_db(self) -> None:
        """Create tables, indexes, and apply idempotent migrations on startup."""
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        with self.connect() as conn:
            conn.execute("PRAGMA journal_mode = WAL;")
            conn.execute("PRAGMA synchronous = NORMAL;")
            conn.executescript(SCHEMA_SQL)

            current_version = conn.execute("PRAGMA user_version;").fetchone()[0]
            if current_version < SCHEMA_VERSION:
                # Future migrations can be added conditionally per version step.
                conn.execute(f"PRAGMA user_version = {SCHEMA_VERSION};")

    def create_source(
        self,
        *,
        source_type: str,
        name: str,
        url: str,
        poll_interval_sec: int,
    ) -> dict[str, Any]:
        with self.connect() as conn:
            try:
                cur = conn.execute(
                    """
                    INSERT INTO sources (type, name, url, poll_interval_sec, enabled)
                    VALUES (?, ?, ?, ?, 1)
                    """,
                    (source_type, name.strip(), url.strip(), int(poll_interval_sec)),
                )
            except sqlite3.IntegrityError as exc:
                raise DuplicateSourceError(f"Source already exists for URL: {url}") from exc
            row = conn.execute("SELECT * FROM sources WHERE id = ?", (cur.lastrowid,)).fetchone()
            return _row_to_source(row)

    def list_sources(self, *, enabled_only: bool = False) -> list[dict[str, Any]]:
        query = "SELECT * FROM sources"
        if enabled_only:
            query += " WHERE enabled = 1"
        query += " ORDER BY id ASC"
        with self.connect() as conn:
            rows = conn.execute(query).fetchall()
            return [_row_to_source(r) for r in rows]

    def get_source(self, source_id: int) -> dict[str, Any]:
        with self.connect() as conn:
            row = conn.execute("SELECT * FROM sources WHERE id = ?", (source_id,)).fetchone()
            if row is None:
                raise SourceNotFoundError(f"Source {source_id} not found")
            return _row_to_source(row)

    def update_source(
        self,
        source_id: int,
        *,
        enabled: bool | None = None,
        poll_interval_sec: int | None = None,
    ) -> dict[str, Any]:
        updates: list[str] = []
        params: list[Any] = []
        if enabled is not None:
            updates.append("enabled = ?")
            params.append(1 if enabled else 0)
        if poll_interval_sec is not None:
            updates.append("poll_interval_sec = ?")
            params.append(int(poll_interval_sec))

        with self.connect() as conn:
            if updates:
                params.append(source_id)
                cur = conn.execute(
                    f"UPDATE sources SET {', '.join(updates)} WHERE id = ?",
                    params,
                )
                if cur.rowcount == 0:
                    raise SourceNotFoundError(f"Source {source_id} not found")
            row = conn.execute("SELECT * FROM sources WHERE id = ?", (source_id,)).fetchone()
            if row is None:
                raise SourceNotFoundError(f"Source {source_id} not found")
            return _row_to_source(row)

    def get_due_sources(self, now_ts: int | None = None) -> list[dict[str, Any]]:
        """Return enabled sources due for polling, applying exponential backoff on errors."""
        now = int(time.time()) if now_ts is None else int(now_ts)
        sources = self.list_sources(enabled_only=True)
        due: list[dict[str, Any]] = []
        for src in sources:
            last_polled = src["last_polled_at"]
            if last_polled is None:
                due.append(src)
                continue
            base_interval = max(30, int(src["poll_interval_sec"]))
            error_count = int(src["error_count"])
            if error_count > 0:
                multiplier = 2 ** min(error_count, 6)
                effective_interval = min(base_interval * multiplier, 21600)
            else:
                effective_interval = base_interval
            if now - int(last_polled) >= effective_interval:
                due.append(src)
        return due

    def record_poll_success(
        self,
        source_id: int,
        *,
        polled_at: int,
        etag: str | None = None,
        last_modified: str | None = None,
    ) -> None:
        with self.connect() as conn:
            conn.execute(
                """
                UPDATE sources
                SET last_polled_at = ?,
                    etag = COALESCE(?, etag),
                    last_modified = COALESCE(?, last_modified),
                    error_count = 0,
                    last_error = NULL
                WHERE id = ?
                """,
                (polled_at, etag, last_modified, source_id),
            )

    def record_poll_not_modified(
        self,
        source_id: int,
        *,
        polled_at: int,
        etag: str | None = None,
        last_modified: str | None = None,
    ) -> None:
        self.record_poll_success(
            source_id,
            polled_at=polled_at,
            etag=etag,
            last_modified=last_modified,
        )

    def record_poll_skipped(self, source_id: int, *, polled_at: int, reason: str) -> None:
        """Advance last_polled_at without incrementing error_count (e.g. X_BRIDGE_URL unset)."""
        with self.connect() as conn:
            conn.execute(
                """
                UPDATE sources
                SET last_polled_at = ?,
                    last_error = ?
                WHERE id = ?
                """,
                (polled_at, reason[:500], source_id),
            )

    def record_poll_error(self, source_id: int, *, polled_at: int, error_message: str) -> None:
        truncated = (error_message or "Unknown error")[:500]
        with self.connect() as conn:
            conn.execute(
                """
                UPDATE sources
                SET last_polled_at = ?,
                    error_count = error_count + 1,
                    last_error = ?
                WHERE id = ?
                """,
                (polled_at, truncated, source_id),
            )

    def upsert_items(
        self,
        source_id: int,
        items: list[NormalizedItem],
        *,
        fetched_at: int | None = None,
    ) -> tuple[int, int]:
        """Insert normalized items idempotently by guid_hash. Returns (inserted, skipped)."""
        if not items:
            return (0, 0)
        ts = int(time.time()) if fetched_at is None else int(fetched_at)
        inserted = 0
        with self.connect() as conn:
            for item in items:
                cur = conn.execute(
                    """
                    INSERT OR IGNORE INTO items (
                        source_id,
                        guid_hash,
                        canonical_url,
                        title,
                        author,
                        summary,
                        media_url,
                        published_at,
                        fetched_at,
                        meta_json
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        source_id,
                        item.guid_hash,
                        item.canonical_url,
                        item.title,
                        item.author,
                        item.summary,
                        item.media_url,
                        item.published_at,
                        ts,
                        item.meta_json,
                    ),
                )
                if cur.rowcount == 1:
                    inserted += 1
        skipped = len(items) - inserted
        return (inserted, skipped)

    def get_sync_items(
        self,
        *,
        since: int = 0,
        limit: int = 200,
        after_id: int | None = None,
    ) -> dict[str, Any]:
        """Fetch incremental items ordered by (fetched_at ASC, id ASC).

        When `after_id` is provided, pagination safely breaks ties among items sharing
        the exact same `fetched_at` second. When omitted, strictly filters `fetched_at > since`.
        """
        bounded_limit = max(1, min(int(limit), 500))
        with self.connect() as conn:
            if after_id is not None:
                rows = conn.execute(
                    """
                    SELECT
                        i.id, i.source_id, i.guid_hash, i.canonical_url,
                        i.title, i.author, i.summary, i.media_url,
                        i.published_at, i.fetched_at, i.meta_json,
                        s.type AS source_type, s.name AS source_name
                    FROM items i
                    LEFT JOIN sources s ON s.id = i.source_id
                    WHERE i.fetched_at > ? OR (i.fetched_at = ? AND i.id > ?)
                    ORDER BY i.fetched_at ASC, i.id ASC
                    LIMIT ?
                    """,
                    (since, since, after_id, bounded_limit + 1),
                ).fetchall()
            else:
                rows = conn.execute(
                    """
                    SELECT
                        i.id, i.source_id, i.guid_hash, i.canonical_url,
                        i.title, i.author, i.summary, i.media_url,
                        i.published_at, i.fetched_at, i.meta_json,
                        s.type AS source_type, s.name AS source_name
                    FROM items i
                    LEFT JOIN sources s ON s.id = i.source_id
                    WHERE i.fetched_at > ?
                    ORDER BY i.fetched_at ASC, i.id ASC
                    LIMIT ?
                    """,
                    (since, bounded_limit + 1),
                ).fetchall()

        has_more = len(rows) > bounded_limit
        page_rows = rows[:bounded_limit]
        items = [_row_to_item(r) for r in page_rows]

        if items:
            next_cursor = int(items[-1]["fetched_at"])
            next_after_id = int(items[-1]["id"])
        else:
            next_cursor = int(since)
            next_after_id = after_id

        return {
            "items": items,
            "next_cursor": next_cursor,
            "next_after_id": next_after_id,
            "has_more": has_more,
        }

    def prune_old_items(
        self,
        retention_days: int,
        *,
        now_ts: int | None = None,
        vacuum: bool = True,
    ) -> int:
        """Delete items older than retention_days (by fetched_at) and optionally VACUUM."""
        now = int(time.time()) if now_ts is None else int(now_ts)
        cutoff = now - (max(1, int(retention_days)) * 86400)
        with self.connect() as conn:
            cur = conn.execute("DELETE FROM items WHERE fetched_at < ?", (cutoff,))
            deleted = cur.rowcount

        if deleted > 0 and vacuum:
            self.vacuum()
        return deleted

    def vacuum(self) -> None:
        """Run SQLite VACUUM outside a transaction to reclaim disk space."""
        conn = sqlite3.connect(str(self.db_path), timeout=30.0, isolation_level=None)
        try:
            conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")
            conn.execute("VACUUM;")
        finally:
            conn.close()

    def get_db_size_mb(self) -> float:
        total_bytes = 0
        for suffix in ("", "-wal", "-shm"):
            path = f"{self.db_path}{suffix}"
            if os.path.exists(path):
                try:
                    total_bytes += os.path.getsize(path)
                except OSError:
                    pass
        return round(total_bytes / (1024 * 1024), 4)

    def get_health_stats(self, *, retention_days: int) -> dict[str, Any]:
        with self.connect() as conn:
            last_polled_at = conn.execute("SELECT MAX(last_polled_at) FROM sources").fetchone()[0]
            source_error_count = conn.execute(
                "SELECT COUNT(*) FROM sources WHERE enabled = 1 AND error_count > 0"
            ).fetchone()[0]
            total_items = conn.execute("SELECT COUNT(*) FROM items").fetchone()[0]
            conn.execute("SELECT 1").fetchone()

        return {
            "status": "ok",
            "db_size_mb": self.get_db_size_mb(),
            "last_polled_at": last_polled_at,
            "source_error_count": int(source_error_count),
            "total_items": int(total_items),
            "retention_days": int(retention_days),
        }


def _row_to_source(row: sqlite3.Row) -> dict[str, Any]:
    return {
        "id": int(row["id"]),
        "type": str(row["type"]),
        "name": str(row["name"]),
        "url": str(row["url"]),
        "etag": row["etag"],
        "last_modified": row["last_modified"],
        "poll_interval_sec": int(row["poll_interval_sec"]),
        "last_polled_at": row["last_polled_at"],
        "error_count": int(row["error_count"]),
        "last_error": row["last_error"],
        "enabled": bool(row["enabled"]),
    }


def _row_to_item(row: sqlite3.Row) -> dict[str, Any]:
    return {
        "id": int(row["id"]),
        "source_id": int(row["source_id"]),
        "guid_hash": str(row["guid_hash"]),
        "canonical_url": str(row["canonical_url"]),
        "title": str(row["title"]),
        "author": row["author"],
        "summary": row["summary"],
        "media_url": row["media_url"],
        "published_at": int(row["published_at"]),
        "fetched_at": int(row["fetched_at"]),
        "meta_json": row["meta_json"],
        "source_type": row["source_type"],
        "source_name": row["source_name"],
    }
