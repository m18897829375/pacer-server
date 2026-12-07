"""SQLite persistence for queued-task recovery and idempotency (aiosqlite)."""
from __future__ import annotations

import time

import aiosqlite

_SCHEMA = """
CREATE TABLE IF NOT EXISTS tasks (
    request_id    TEXT PRIMARY KEY,
    tier          INTEGER NOT NULL,
    status        TEXT NOT NULL,
    promotions    INTEGER NOT NULL DEFAULT 0,
    enqueue_ts    REAL NOT NULL,
    release_ts    REAL,
    done_ts       REAL,
    first_byte_ts REAL,
    max_tokens    INTEGER NOT NULL DEFAULT 0,
    error         TEXT,
    path          TEXT NOT NULL,
    body_json     TEXT NOT NULL,
    headers_json  TEXT NOT NULL,
    attempt       INTEGER NOT NULL DEFAULT 1
);
CREATE INDEX IF NOT EXISTS idx_tasks_status ON tasks(status);
"""

# M2: retries of the same idempotency key after a terminal state are a new
# "attempt" of the same logical request.  The column is added to pre-existing
# databases by `_migrate()` (production pacer.db predates this fix).
_ATTEMPT_COLUMN = ("attempt", "ALTER TABLE tasks ADD COLUMN attempt INTEGER "
                              "NOT NULL DEFAULT 1")

# Terminal rows do not need the prompt any more (M3): drop the body so the DB
# does not retain full prompts forever.  Applied by mark_completed/mark_failed/
# mark_cancelled/orphan_released.
_TERMINAL_BODY = "body_json = ''"

# M2: TTL applies to these states only; queued/released/recovered rows are live.
TERMINAL_STATUSES = ("completed", "failed", "cancelled", "orphaned")


class Store:
    """Single-connection async wrapper; all calls are serialized by the loop."""

    def __init__(self, path: str):
        self._path = path
        self._db: aiosqlite.Connection | None = None

    async def open(self) -> None:
        self._db = await aiosqlite.connect(self._path)
        self._db.row_factory = aiosqlite.Row
        # M3/M10: WAL + NORMAL turns each state write into one (usually cheap)
        # commit instead of a rollback-journal fsync; busy_timeout keeps an
        # external reader (debug script) from turning into "database is locked".
        await self._db.execute("PRAGMA journal_mode=WAL")
        await self._db.execute("PRAGMA synchronous=NORMAL")
        await self._db.execute("PRAGMA busy_timeout=5000")
        await self._db.executescript(_SCHEMA)
        await self._migrate()
        await self._db.commit()

    async def _migrate(self) -> None:
        """Add columns introduced after the first release (M2: `attempt`)."""
        cur = await self._db.execute("PRAGMA table_info(tasks)")
        cols = {row[1] for row in await cur.fetchall()}
        name, ddl = _ATTEMPT_COLUMN
        if name not in cols:
            await self._db.execute(ddl)
            await self._db.commit()

    async def close(self) -> None:
        if self._db is not None:
            await self._db.close()
            self._db = None

    async def ping(self) -> None:
        """Cheap read used by /readyz: raises if the DB is gone/unwritable."""
        cur = await self._db.execute("SELECT 1")
        await cur.fetchone()

    async def insert(self, task, headers_json: str) -> None:
        """Raise aiosqlite.IntegrityError on duplicate request_id."""
        await self._db.execute(
            "INSERT INTO tasks (request_id, tier, status, promotions, enqueue_ts,"
            " max_tokens, path, body_json, headers_json, attempt)"
            " VALUES (?,?,?,?,?,?,?,?,?,?)",
            (
                task.request_id, task.tier, "queued", task.promotions,
                task.enqueue_wall, task.max_tokens, task.path,
                task.body.decode("utf-8", "replace"), headers_json,
                int(getattr(task, "attempt", 1) or 1),
            ),
        )
        await self._db.commit()

    async def get(self, request_id: str) -> dict | None:
        cur = await self._db.execute(
            "SELECT * FROM tasks WHERE request_id = ?", (request_id,)
        )
        row = await cur.fetchone()
        return dict(row) if row is not None else None

    async def _set(self, request_id: str, sql_tail: str, params: tuple) -> None:
        await self._db.execute(
            f"UPDATE tasks SET {sql_tail} WHERE request_id = ?", (*params, request_id)
        )
        await self._db.commit()

    async def mark_released(self, request_id: str, ts: float) -> None:
        await self._set(request_id, "status = 'released', release_ts = ?", (ts,))

    async def mark_first_byte(self, request_id: str, ts: float) -> None:
        await self._set(request_id, "first_byte_ts = ?", (ts,))

    async def mark_completed(self, request_id: str, ts: float) -> None:
        await self._set(
            request_id,
            "status = 'completed', done_ts = ?, " + _TERMINAL_BODY,
            (ts,),
        )

    async def mark_failed(self, request_id: str, error: str,
                          ts: float | None = None) -> None:
        await self._set(
            request_id,
            "status = 'failed', done_ts = ?, error = ?, " + _TERMINAL_BODY,
            (time.time() if ts is None else ts, error[:300]),
        )

    async def mark_cancelled(self, request_id: str, reason: str,
                             ts: float | None = None) -> None:
        """M2/M7: a cancellation is its own terminal state, not a failure.

        `reason` is the cancellation cause (admin_delete / queue_timeout /
        client_disconnected_while_queued / client_closed); it is stored in the
        `error` column so /queue/status/{id} can explain the terminal state
        without a schema change that older readers would trip over.
        """
        await self._set(
            request_id,
            "status = 'cancelled', done_ts = ?, error = ?, " + _TERMINAL_BODY,
            (time.time() if ts is None else ts, reason[:300]),
        )

    async def mark_promotions(self, request_id: str, promotions: int) -> None:
        await self._set(request_id, "promotions = ?", (promotions,))

    async def update_payload(self, request_id: str, path: str, body: bytes,
                             headers_json: str, enqueue_ts: float) -> None:
        await self._set(
            request_id,
            "path = ?, body_json = ?, headers_json = ?, enqueue_ts = ?",
            (path, body.decode("utf-8", "replace"), headers_json, enqueue_ts),
        )

    async def orphan_released(self) -> int:
        """Startup: a `released` row can never be replayed -> orphaned.

        M2: orphaned is a terminal state, so it gets a `done_ts` (the TTL sweep
        and /queue/status/{id} both need it); previously it stayed NULL forever.
        """
        cur = await self._db.execute(
            "UPDATE tasks SET status = 'orphaned', done_ts = ?, " + _TERMINAL_BODY
            + " WHERE status = 'released'",
            (time.time(),),
        )
        await self._db.commit()
        return cur.rowcount

    async def load_queued(self) -> list[dict]:
        cur = await self._db.execute(
            "SELECT * FROM tasks WHERE status = 'queued' ORDER BY tier, enqueue_ts"
        )
        return [dict(r) for r in await cur.fetchall()]

    async def delete(self, request_id: str) -> None:
        await self._db.execute("DELETE FROM tasks WHERE request_id = ?", (request_id,))
        await self._db.commit()

    async def purge_terminal(self, ttl_seconds: float) -> int:
        """M2: drop terminal rows older than `ttl_seconds` (returns rowcount).

        Without it every completed/failed/cancelled/orphaned row lived forever,
        so `pacer.db` and the meaning of /queue/status/{id} drifted with uptime.
        Rows without a `done_ts` (should not happen for a terminal state) are
        left alone.
        """
        cutoff = time.time() - max(0.0, float(ttl_seconds))
        placeholders = ",".join("?" for _ in TERMINAL_STATUSES)
        cur = await self._db.execute(
            f"DELETE FROM tasks WHERE status IN ({placeholders})"
            " AND done_ts IS NOT NULL AND done_ts < ?",
            (*TERMINAL_STATUSES, cutoff),
        )
        await self._db.commit()
        return cur.rowcount
