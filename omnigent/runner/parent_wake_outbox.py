"""Durable SQLite-backed outbox and periodic sweeper for parent wake notices.

Keeps pending, stranded, and refused parent-wake notifications on disk (WAL
SQLite) so a runner restart or transient server outage cannot leave an
orchestrator session idle forever after a child finishes.
"""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import logging
import sqlite3
import threading
import time
from collections.abc import Awaitable, Callable
from pathlib import Path

import httpx

from omnigent.debug_logging import runner_primary_session_id
from omnigent.runner.subagent_work import (
    SUBAGENT_DELIVERED_ID_LABEL_KEY,
    _deliver_subagent_wake_post,
)
from omnigent.util.session_lifecycle import is_session_closed

_logger = logging.getLogger("omnigent.runner.app")

# Periodic sweeper cadence and exponential backoff bounds.
PARENT_WAKE_SWEEP_INTERVAL_S = 10.0
PARENT_WAKE_RETRY_BASE_DELAY_S = 10.0
PARENT_WAKE_RETRY_MAX_DELAY_S = 60.0
PARENT_WAKE_MAX_ATTEMPTS = 30
PARENT_WAKE_TTL_S = 3600.0

_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS parent_wake_outbox (
    parent_session_id TEXT NOT NULL,
    wake_id TEXT NOT NULL,
    stable_id TEXT NOT NULL,
    trigger_id TEXT NOT NULL,
    source_id TEXT NOT NULL,
    notice TEXT NOT NULL,
    created_by TEXT,
    is_rewake INTEGER NOT NULL DEFAULT 0,
    notice_key TEXT NOT NULL DEFAULT '',
    kind TEXT NOT NULL DEFAULT 'pending',
    work_id TEXT,
    attempt_count INTEGER NOT NULL DEFAULT 0,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    next_retry_at REAL NOT NULL,
    last_error TEXT,
    PRIMARY KEY (parent_session_id, wake_id)
);
CREATE INDEX IF NOT EXISTS idx_parent_wake_outbox_next_retry
    ON parent_wake_outbox (next_retry_at, created_at);
"""


def default_wake_outbox_path(data_dir: Path) -> Path:
    """Return the default SQLite path for the runner parent-wake outbox."""
    return data_dir / "runner" / "parent_wake_outbox.sqlite3"


def extract_subagent_work_id(trigger_id: str) -> str | None:
    """Extract the sub-agent ``work_id`` from ``subagent:<work_id>:<status>``."""
    parts = trigger_id.split(":", 2)
    if len(parts) == 3 and parts[0] == "subagent" and parts[1]:
        return parts[1]
    return None


@dataclasses.dataclass(frozen=True)
class ParentWakeRecord:
    """One persisted parent-wake notification waiting for confirmed delivery."""

    parent_session_id: str
    wake_id: str
    stable_id: str
    trigger_id: str
    source_id: str
    notice: str
    created_by: str | None
    is_rewake: bool
    notice_key: str
    kind: str
    work_id: str | None
    attempt_count: int
    created_at: float
    updated_at: float
    next_retry_at: float
    last_error: str | None


class ParentWakeOutbox:
    """Thread-safe SQLite WAL store for durable parent-wake delivery."""

    def __init__(
        self,
        db_path: Path | None = None,
        *,
        base_delay_s: float = PARENT_WAKE_RETRY_BASE_DELAY_S,
        max_delay_s: float = PARENT_WAKE_RETRY_MAX_DELAY_S,
        max_attempts: int = PARENT_WAKE_MAX_ATTEMPTS,
        ttl_s: float = PARENT_WAKE_TTL_S,
        clock: Callable[[], float] | None = None,
    ) -> None:
        self._db_path = db_path
        self._base_delay_s = max(0.0, base_delay_s)
        self._max_delay_s = max(self._base_delay_s, max_delay_s)
        self._max_attempts = max(1, max_attempts)
        self._ttl_s = max(1.0, ttl_s)
        self._clock = clock or time.time
        self._lock = threading.Lock()
        self._closed = False

        if db_path is not None:
            db_path.parent.mkdir(parents=True, exist_ok=True)
            target = str(db_path)
        else:
            target = ":memory:"

        self._conn = sqlite3.connect(
            target,
            timeout=5.0,
            check_same_thread=False,
        )
        self._conn.row_factory = sqlite3.Row
        with self._lock:
            if db_path is not None:
                self._conn.execute("PRAGMA journal_mode=WAL")
                self._conn.execute("PRAGMA synchronous=NORMAL")
            self._conn.execute("PRAGMA busy_timeout=5000")
            self._conn.executescript(_SCHEMA_SQL)
            self._conn.commit()

    @property
    def db_path(self) -> Path | None:
        """Path to the backing SQLite database, or ``None`` when in-memory."""
        return self._db_path

    def _now(self, now: float | None) -> float:
        return self._clock() if now is None else now

    @staticmethod
    def _row_to_record(row: sqlite3.Row) -> ParentWakeRecord:
        return ParentWakeRecord(
            parent_session_id=str(row["parent_session_id"]),
            wake_id=str(row["wake_id"]),
            stable_id=str(row["stable_id"]),
            trigger_id=str(row["trigger_id"]),
            source_id=str(row["source_id"]),
            notice=str(row["notice"]),
            created_by=str(row["created_by"]) if row["created_by"] is not None else None,
            is_rewake=bool(row["is_rewake"]),
            notice_key=str(row["notice_key"]),
            kind=str(row["kind"]),
            work_id=str(row["work_id"]) if row["work_id"] is not None else None,
            attempt_count=int(row["attempt_count"]),
            created_at=float(row["created_at"]),
            updated_at=float(row["updated_at"]),
            next_retry_at=float(row["next_retry_at"]),
            last_error=str(row["last_error"]) if row["last_error"] is not None else None,
        )

    def enqueue(
        self,
        *,
        parent_session_id: str,
        wake_id: str,
        stable_id: str,
        trigger_id: str,
        source_id: str,
        notice: str,
        created_by: str | None = None,
        is_rewake: bool = False,
        notice_key: str = "",
        kind: str = "pending",
        work_id: str | None = None,
        next_retry_at: float | None = None,
        now: float | None = None,
    ) -> ParentWakeRecord:
        """Idempotently persist a pending wake keyed by ``(parent_session_id, wake_id)``.

        Re-enqueuing an existing key preserves ``stable_id``, ``attempt_count``,
        and ``created_at`` so server-side deduplication and TTL bounds remain
        stable across retries and restarts.
        """
        ts = self._now(now)
        retry_at = ts + self._base_delay_s if next_retry_at is None else next_retry_at
        resolved_work_id = work_id if work_id is not None else extract_subagent_work_id(trigger_id)
        with self._lock:
            if self._closed:
                raise RuntimeError("ParentWakeOutbox is closed")
            existing = self._conn.execute(
                """
                SELECT * FROM parent_wake_outbox
                WHERE parent_session_id = ? AND wake_id = ?
                """,
                (parent_session_id, wake_id),
            ).fetchone()
            if existing is None:
                self._conn.execute(
                    """
                    INSERT INTO parent_wake_outbox (
                        parent_session_id, wake_id, stable_id, trigger_id, source_id,
                        notice, created_by, is_rewake, notice_key, kind, work_id,
                        attempt_count, created_at, updated_at, next_retry_at, last_error
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?, NULL)
                    """,
                    (
                        parent_session_id,
                        wake_id,
                        stable_id,
                        trigger_id,
                        source_id,
                        notice,
                        created_by,
                        int(is_rewake),
                        notice_key,
                        kind,
                        resolved_work_id,
                        ts,
                        ts,
                        retry_at,
                    ),
                )
            else:
                self._conn.execute(
                    """
                    UPDATE parent_wake_outbox
                    SET source_id = ?,
                        notice = ?,
                        created_by = ?,
                        is_rewake = ?,
                        notice_key = ?,
                        kind = ?,
                        work_id = COALESCE(?, work_id),
                        updated_at = ?,
                        next_retry_at = ?
                    WHERE parent_session_id = ? AND wake_id = ?
                    """,
                    (
                        source_id,
                        notice,
                        created_by,
                        int(is_rewake),
                        notice_key,
                        kind,
                        resolved_work_id,
                        ts,
                        retry_at,
                        parent_session_id,
                        wake_id,
                    ),
                )
            self._conn.commit()
            row = self._conn.execute(
                """
                SELECT * FROM parent_wake_outbox
                WHERE parent_session_id = ? AND wake_id = ?
                """,
                (parent_session_id, wake_id),
            ).fetchone()
            assert row is not None
            return self._row_to_record(row)

    def mark_failed(
        self,
        parent_session_id: str,
        wake_id: str,
        *,
        kind: str = "stranded",
        error: str | None = None,
        now: float | None = None,
    ) -> ParentWakeRecord | None:
        """Record a failed delivery attempt with exponential backoff.

        Drops the record once ``attempt_count`` reaches ``max_attempts`` or the
        record exceeds ``ttl_s``.
        """
        ts = self._now(now)
        with self._lock:
            if self._closed:
                return None
            row = self._conn.execute(
                """
                SELECT * FROM parent_wake_outbox
                WHERE parent_session_id = ? AND wake_id = ?
                """,
                (parent_session_id, wake_id),
            ).fetchone()
            if row is None:
                return None
            attempts = int(row["attempt_count"]) + 1
            created_at = float(row["created_at"])
            if attempts >= self._max_attempts or (ts - created_at) >= self._ttl_s:
                self._conn.execute(
                    """
                    DELETE FROM parent_wake_outbox
                    WHERE parent_session_id = ? AND wake_id = ?
                    """,
                    (parent_session_id, wake_id),
                )
                self._conn.commit()
                _logger.warning(
                    "Dropping expired parent wake outbox entry parent=%s wake_id=%s "
                    "attempts=%d age_s=%.0f",
                    parent_session_id,
                    wake_id,
                    attempts,
                    max(0.0, ts - created_at),
                    extra={"session_id": runner_primary_session_id()},
                )
                return None
            delay_s = min(
                self._base_delay_s * (2 ** (attempts - 1)),
                self._max_delay_s,
            )
            next_retry = ts + delay_s
            self._conn.execute(
                """
                UPDATE parent_wake_outbox
                SET attempt_count = ?,
                    kind = ?,
                    updated_at = ?,
                    next_retry_at = ?,
                    last_error = ?
                WHERE parent_session_id = ? AND wake_id = ?
                """,
                (attempts, kind, ts, next_retry, error, parent_session_id, wake_id),
            )
            self._conn.commit()
            updated = self._conn.execute(
                """
                SELECT * FROM parent_wake_outbox
                WHERE parent_session_id = ? AND wake_id = ?
                """,
                (parent_session_id, wake_id),
            ).fetchone()
            return self._row_to_record(updated) if updated is not None else None

    def mark_delivered(self, parent_session_id: str, wake_id: str) -> bool:
        """Delete one wake record after delivery is confirmed."""
        with self._lock:
            if self._closed:
                return False
            cur = self._conn.execute(
                """
                DELETE FROM parent_wake_outbox
                WHERE parent_session_id = ? AND wake_id = ?
                """,
                (parent_session_id, wake_id),
            )
            self._conn.commit()
            return cur.rowcount > 0

    def clear_parent(self, parent_session_id: str) -> int:
        """Delete all pending wake records for *parent_session_id*."""
        with self._lock:
            if self._closed:
                return 0
            cur = self._conn.execute(
                "DELETE FROM parent_wake_outbox WHERE parent_session_id = ?",
                (parent_session_id,),
            )
            self._conn.commit()
            return cur.rowcount

    def mark_all_due_now(self, *, now: float | None = None) -> int:
        """Reset ``next_retry_at`` to *now* so reconnect retries immediately."""
        ts = self._now(now)
        with self._lock:
            if self._closed:
                return 0
            cur = self._conn.execute(
                "UPDATE parent_wake_outbox SET next_retry_at = ? WHERE next_retry_at > ?",
                (ts, ts),
            )
            self._conn.commit()
            return cur.rowcount

    def prune_expired(self, *, now: float | None = None) -> int:
        """Remove entries that have exceeded TTL or max attempts."""
        ts = self._now(now)
        cutoff = ts - self._ttl_s
        with self._lock:
            if self._closed:
                return 0
            cur = self._conn.execute(
                """
                DELETE FROM parent_wake_outbox
                WHERE attempt_count >= ? OR created_at <= ?
                """,
                (self._max_attempts, cutoff),
            )
            self._conn.commit()
            return cur.rowcount

    def due_entries(
        self,
        *,
        now: float | None = None,
        limit: int = 100,
    ) -> list[ParentWakeRecord]:
        """Prune expired entries and return those due for retry."""
        ts = self._now(now)
        cutoff = ts - self._ttl_s
        with self._lock:
            if self._closed:
                return []
            self._conn.execute(
                """
                DELETE FROM parent_wake_outbox
                WHERE attempt_count >= ? OR created_at <= ?
                """,
                (self._max_attempts, cutoff),
            )
            self._conn.commit()
            rows = self._conn.execute(
                """
                SELECT * FROM parent_wake_outbox
                WHERE next_retry_at <= ?
                ORDER BY next_retry_at ASC, created_at ASC
                LIMIT ?
                """,
                (ts, limit),
            ).fetchall()
            return [self._row_to_record(row) for row in rows]

    def list_entries(self, *, parent_session_id: str | None = None) -> list[ParentWakeRecord]:
        """Return all stored wake records (optionally scoped to one parent)."""
        with self._lock:
            if self._closed:
                return []
            if parent_session_id is not None:
                rows = self._conn.execute(
                    """
                    SELECT * FROM parent_wake_outbox
                    WHERE parent_session_id = ?
                    ORDER BY created_at ASC
                    """,
                    (parent_session_id,),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM parent_wake_outbox ORDER BY next_retry_at ASC, created_at ASC"
                ).fetchall()
            return [self._row_to_record(row) for row in rows]

    def close(self) -> None:
        """Close the backing SQLite connection."""
        with self._lock:
            if self._closed:
                return
            self._closed = True
            self._conn.close()


async def _should_drop_wake_from_server_state(
    server_client: httpx.AsyncClient,
    record: ParentWakeRecord,
) -> tuple[bool, bool, str | None]:
    """Check server state to decide if *record* is obsolete or server unreachable.

    :returns: ``(should_drop, transient_error, reason)`` where ``should_drop``
        means the parent is deleted/archived/closed or already consumed this
        child result, and ``transient_error`` means the server could not be
        reached so delivery should back off.
    """
    try:
        # custom-lint: disable-next=server-call-retry -- the outbox backs off a 429 itself
        parent_resp = await server_client.get(
            f"/v1/sessions/{record.parent_session_id}",
            timeout=10.0,
        )
    except (TimeoutError, httpx.HTTPError) as exc:
        return False, True, f"parent lookup failed: {exc!r}"

    if parent_resp.status_code in (404, 410):
        return True, False, "parent session deleted"
    if parent_resp.status_code >= 500 or parent_resp.status_code in (408, 429):
        return False, True, f"parent lookup returned HTTP {parent_resp.status_code}"
    if parent_resp.status_code == 200:
        try:
            parent_data = parent_resp.json()
        except ValueError:
            parent_data = None
        if isinstance(parent_data, dict):
            if parent_data.get("archived") is True:
                return True, False, "parent session archived"
            labels = parent_data.get("labels")
            title = parent_data.get("title")
            if is_session_closed(
                labels if isinstance(labels, dict) else None,
                title if isinstance(title, str) else None,
            ):
                return True, False, "parent session closed"

    # If this wake is for a specific sub-agent dispatch, check whether a newer
    # parent turn already drained and stamped the delivery receipt on the child.
    if record.work_id and record.source_id:
        with contextlib.suppress(TimeoutError, httpx.HTTPError, ValueError):
            # custom-lint: disable-next=server-call-retry -- best effort; failure delivers the wake
            child_resp = await server_client.get(
                f"/v1/sessions/{record.source_id}",
                timeout=10.0,
            )
            if child_resp.status_code == 200:
                child_data = child_resp.json()
                labels = child_data.get("labels") if isinstance(child_data, dict) else None
                if (
                    isinstance(labels, dict)
                    and labels.get(SUBAGENT_DELIVERED_ID_LABEL_KEY) == record.work_id
                ):
                    return True, False, "child result already consumed by parent"

    return False, False, None


async def sweep_parent_wake_outbox(
    outbox: ParentWakeOutbox,
    *,
    server_client: httpx.AsyncClient,
    is_wake_in_flight: Callable[[str], bool],
    is_local_inbox_drained: Callable[[str], bool],
    on_wake_started: Callable[[str], None] | None = None,
    on_wake_delivered: Callable[[ParentWakeRecord], None] | None = None,
    on_wake_failed: Callable[[ParentWakeRecord], None] | None = None,
    deliver_wake: Callable[..., Awaitable[bool]] = _deliver_subagent_wake_post,
    now: float | None = None,
) -> int:
    """Process due entries from *outbox* once.

    :returns: Number of entries whose delivery was confirmed in this sweep.
    """
    due = outbox.due_entries(now=now)
    if not due:
        return 0
    delivered_count = 0
    for record in due:
        parent_id = record.parent_session_id
        if is_wake_in_flight(parent_id):
            continue
        if is_local_inbox_drained(parent_id):
            outbox.mark_delivered(parent_id, record.wake_id)
            if on_wake_delivered is not None:
                on_wake_delivered(record)
            continue

        should_drop, transient_error, reason = await _should_drop_wake_from_server_state(
            server_client,
            record,
        )
        if should_drop:
            _logger.info(
                "Clearing obsolete parent wake parent=%s wake_id=%s (%s)",
                parent_id,
                record.wake_id,
                reason,
                extra={"session_id": runner_primary_session_id()},
            )
            if reason and "parent session" in reason:
                outbox.clear_parent(parent_id)
            else:
                outbox.mark_delivered(parent_id, record.wake_id)
            if on_wake_delivered is not None:
                on_wake_delivered(record)
            continue
        if transient_error:
            outbox.mark_failed(parent_id, record.wake_id, kind="stranded", error=reason, now=now)
            continue

        if on_wake_started is not None:
            on_wake_started(parent_id)
        try:
            delivered = await deliver_wake(
                server_client,
                parent_id,
                record.notice,
                created_by=record.created_by,
                stable_id=record.stable_id,
            )
        except asyncio.CancelledError:
            if on_wake_failed is not None:
                on_wake_failed(record)
            raise
        except Exception as exc:  # noqa: BLE001 - sweeper must never die on transport errors
            delivered = False
            _logger.warning(
                "Parent wake sweeper delivery raised for parent=%s wake_id=%s: %r",
                parent_id,
                record.wake_id,
                exc,
                extra={"session_id": runner_primary_session_id()},
            )

        if delivered:
            outbox.mark_delivered(parent_id, record.wake_id)
            delivered_count += 1
            if on_wake_delivered is not None:
                on_wake_delivered(record)
        else:
            outbox.mark_failed(
                parent_id,
                record.wake_id,
                kind="stranded",
                error="wake POST failed",
                now=now,
            )
            if on_wake_failed is not None:
                on_wake_failed(record)
    return delivered_count


async def run_parent_wake_sweeper(
    sweep_once: Callable[[], Awaitable[int]],
    *,
    interval_s: float = PARENT_WAKE_SWEEP_INTERVAL_S,
) -> None:
    """Periodically sweep the durable parent-wake outbox until cancelled."""
    while True:
        try:
            await sweep_once()
        except asyncio.CancelledError:
            raise
        except Exception:
            _logger.warning("Parent wake sweeper tick failed", exc_info=True)
        await asyncio.sleep(interval_s)
