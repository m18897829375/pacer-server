"""Dry-run the M2 `attempt` column migration on a COPY of the production DB.

Copies the live pacer.db (+WAL/SHM) to a temp dir, opens it with
pacer.store.Store (which runs the schema + migration path) and reports the
columns, the backfilled attempt values and what the TTL sweep would delete.
The production instance is never opened for writing.
"""
import asyncio
import shutil
import sqlite3
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
PACER_DIR = HERE.parent.parent
sys.path.insert(0, str(PACER_DIR))

from pacer.store import Store  # noqa: E402

SRC = PACER_DIR / "pacer.db"


async def main():
    tmp = Path(tempfile.mkdtemp(prefix="pacer_migrate_"))
    dst = tmp / "copy.db"
    for suffix in ("", "-wal", "-shm"):
        p = Path(str(SRC) + suffix)
        if p.exists():
            shutil.copy2(p, str(dst) + suffix)
    con = sqlite3.connect(str(dst))
    con.row_factory = sqlite3.Row
    before_cols = [r[1] for r in con.execute("PRAGMA table_info(tasks)")]
    status_counts = {r[0]: r[1] for r in
                     con.execute("SELECT status, COUNT(*) FROM tasks GROUP BY status")}
    con.close()
    print("db copy:", dst)
    print("before columns:", before_cols)
    print("rows by status:", status_counts)

    st = Store(str(dst))
    await st.open()
    try:
        cols = [r[1] for r in await (await st._db.execute(
            "PRAGMA table_info(tasks)")).fetchall()]
        n_attempt1 = (await (await st._db.execute(
            "SELECT COUNT(*) FROM tasks WHERE attempt=1")).fetchone())[0]
        total = (await (await st._db.execute(
            "SELECT COUNT(*) FROM tasks")).fetchone())[0]
        print("after columns:", cols)
        print("rows with attempt=1:", n_attempt1, "/ total:", total)
        purged = await st.purge_terminal(86400.0)
        print("purge_terminal(86400) on the snapshot would delete:", purged)
        left = (await (await st._db.execute(
            "SELECT COUNT(*) FROM tasks")).fetchone())[0]
        print("rows left after that purge:", left)
    finally:
        await st.close()
    shutil.rmtree(tmp, ignore_errors=True)


asyncio.run(main())
