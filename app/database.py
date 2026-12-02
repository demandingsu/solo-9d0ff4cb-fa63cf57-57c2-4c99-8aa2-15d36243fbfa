"""SQLite persistence for cues, costume changes and schedule jobs.

A single file database is used. Write transactions are serialized process-wide
with a lock; reads open short-lived connections. WAL mode allows readers and the
background worker to coexist.
"""
from __future__ import annotations

import json
import os
import sqlite3
import threading
from datetime import datetime, timezone
from typing import Any

from .cancel import controller

_WRITE_LOCK = threading.RLock()

SCHEMA = """
CREATE TABLE IF NOT EXISTS cues (
    id               INTEGER PRIMARY KEY,
    scheduled_second INTEGER NOT NULL CHECK (scheduled_second >= 0),
    extra_cap        INTEGER NOT NULL CHECK (extra_cap >= 0 AND extra_cap <= 20)
);
CREATE TABLE IF NOT EXISTS changes (
    id               INTEGER PRIMARY KEY AUTOINCREMENT,
    actor            TEXT    NOT NULL,
    exit_cue         INTEGER NOT NULL,
    return_cue       INTEGER NOT NULL,
    duration_seconds INTEGER NOT NULL CHECK (duration_seconds > 0),
    created_seq      INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS schedule_jobs (
    id               INTEGER PRIMARY KEY AUTOINCREMENT,
    status           TEXT    NOT NULL,
    total_extra      INTEGER,
    extras_json      TEXT,
    timeline_json    TEXT,
    assignments_json TEXT,
    permutation_json TEXT,
    reasons_json     TEXT,
    input_version    INTEGER NOT NULL,
    snapshot_json    TEXT,
    error            TEXT,
    attempts         INTEGER NOT NULL DEFAULT 0,
    created_at       TEXT    NOT NULL,
    finished_at      TEXT
);
CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
"""


def db_path() -> str:
    return os.environ.get("REHEARSAL_DB", "/data/rehearsal.db")


def connect() -> sqlite3.Connection:
    conn = sqlite3.connect(db_path(), timeout=30, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA foreign_keys=ON")
    conn.execute("PRAGMA busy_timeout=30000")
    return conn


def init_db() -> None:
    with _WRITE_LOCK, connect() as conn:
        conn.executescript(SCHEMA)
        # Lightweight migration for databases created before the retry cap.
        cols = {r["name"] for r in conn.execute("PRAGMA table_info(schedule_jobs)")}
        if "attempts" not in cols:
            conn.execute(
                "ALTER TABLE schedule_jobs ADD COLUMN attempts INTEGER NOT NULL DEFAULT 0"
            )
        conn.execute(
            "INSERT OR IGNORE INTO meta(key, value) VALUES ('data_version', '0')"
        )
        conn.commit()


def write_lock() -> threading.RLock:
    return _WRITE_LOCK


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


# --------------------------------------------------------------------------- #
# versioning
# --------------------------------------------------------------------------- #
def get_version(conn: sqlite3.Connection) -> int:
    row = conn.execute(
        "SELECT value FROM meta WHERE key = 'data_version'"
    ).fetchone()
    return int(row["value"])


def bump_version(conn: sqlite3.Connection) -> int:
    conn.execute(
        "UPDATE meta SET value = CAST(value AS INTEGER) + 1 "
        "WHERE key = 'data_version'"
    )
    # Also trip the in-memory cancellation flag so any search running for an
    # older snapshot aborts and restarts against the newly saved data.
    controller.bump()
    return get_version(conn)


# --------------------------------------------------------------------------- #
# cues
# --------------------------------------------------------------------------- #
def list_cues(conn: sqlite3.Connection) -> list[dict[str, Any]]:
    rows = conn.execute(
        "SELECT id, scheduled_second, extra_cap FROM cues ORDER BY id"
    ).fetchall()
    return [dict(r) for r in rows]


def replace_cues(conn: sqlite3.Connection, cues: list[dict[str, int]]) -> list[dict[str, Any]]:
    """Replace the whole cue set; ids are reassigned 1..n in given order."""
    conn.execute("DELETE FROM cues")
    for idx, cue in enumerate(cues, start=1):
        conn.execute(
            "INSERT INTO cues(id, scheduled_second, extra_cap) VALUES (?, ?, ?)",
            (idx, cue["scheduled_second"], cue["extra_cap"]),
        )
    bump_version(conn)
    return list_cues(conn)


# --------------------------------------------------------------------------- #
# changes
# --------------------------------------------------------------------------- #
def list_changes(conn: sqlite3.Connection) -> list[dict[str, Any]]:
    rows = conn.execute(
        "SELECT id, actor, exit_cue, return_cue, duration_seconds, created_seq "
        "FROM changes ORDER BY id"
    ).fetchall()
    return [dict(r) for r in rows]


def count_changes(conn: sqlite3.Connection) -> int:
    return conn.execute("SELECT COUNT(*) AS n FROM changes").fetchone()["n"]


def get_change(conn: sqlite3.Connection, change_id: int) -> dict[str, Any] | None:
    row = conn.execute(
        "SELECT id, actor, exit_cue, return_cue, duration_seconds, created_seq "
        "FROM changes WHERE id = ?",
        (change_id,),
    ).fetchone()
    return dict(row) if row else None


def insert_change(conn: sqlite3.Connection, change: dict[str, Any]) -> dict[str, Any]:
        next_seq = conn.execute(
            "SELECT COALESCE(MAX(created_seq), 0) + 1 AS s FROM changes"
        ).fetchone()["s"]
        cur = conn.execute(
            "INSERT INTO changes(actor, exit_cue, return_cue, duration_seconds, created_seq) "
            "VALUES (?, ?, ?, ?, ?)",
            (
                change["actor"],
                change["exit_cue"],
                change["return_cue"],
                change["duration_seconds"],
                next_seq,
            ),
        )
        bump_version(conn)
        row = get_change(conn, cur.lastrowid)
        assert row is not None
        return row


def update_duration(conn: sqlite3.Connection, change_id: int, duration: int) -> dict[str, Any]:
    conn.execute(
        "UPDATE changes SET duration_seconds = ? WHERE id = ?",
        (duration, change_id),
    )
    bump_version(conn)
    row = get_change(conn, change_id)
    assert row is not None
    return row


def delete_change(conn: sqlite3.Connection, change_id: int) -> None:
    conn.execute("DELETE FROM changes WHERE id = ?", (change_id,))
    bump_version(conn)


# --------------------------------------------------------------------------- #
# schedule jobs
# --------------------------------------------------------------------------- #
def create_job(conn: sqlite3.Connection, input_version: int, snapshot: str) -> int:
    cur = conn.execute(
        "INSERT INTO schedule_jobs(status, input_version, snapshot_json, created_at) "
        "VALUES ('pending', ?, ?, ?)",
        (input_version, snapshot, now_iso()),
    )
    return cur.lastrowid


def mark_running(conn: sqlite3.Connection, job_id: int) -> None:
    conn.execute("UPDATE schedule_jobs SET status = 'running' WHERE id = ?", (job_id,))


def get_attempts(conn: sqlite3.Connection, job_id: int) -> int:
    row = conn.execute(
        "SELECT attempts FROM schedule_jobs WHERE id = ?", (job_id,)
    ).fetchone()
    return int(row["attempts"]) if row else 0


def set_attempts(conn: sqlite3.Connection, job_id: int, attempts: int) -> None:
    conn.execute(
        "UPDATE schedule_jobs SET attempts = ? WHERE id = ?", (attempts, job_id)
    )


def mark_reschedule(
    conn: sqlite3.Connection,
    job_id: int,
    attempts: int,
    input_version: int,
    snapshot: str,
    reasons: list[str],
) -> None:
    """Terminal state: the retry cap was hit without a current conclusion.

    The hint is persisted (reasons_json + error) so it survives a process
    restart and can be re-read by the original job id.
    """
    conn.execute(
        "UPDATE schedule_jobs SET status='reschedule', total_extra=NULL, "
        "extras_json=NULL, timeline_json=NULL, assignments_json=NULL, "
        "permutation_json=NULL, reasons_json=?, input_version=?, "
        "snapshot_json=?, error=?, attempts=?, finished_at=? WHERE id=?",
        (
            json.dumps(reasons, ensure_ascii=False),
            input_version,
            snapshot,
            "排程计算轮数已达上限仍无法给出当前数据的结论，请重新排程。",
            attempts,
            now_iso(),
            job_id,
        ),
    )


def save_job_result(conn: sqlite3.Connection, job_id: int, result: dict[str, Any]) -> None:
    conn.execute(
        "UPDATE schedule_jobs SET status=?, total_extra=?, extras_json=?, "
        "timeline_json=?, assignments_json=?, permutation_json=?, reasons_json=?, "
        "input_version=?, snapshot_json=?, error=?, attempts=?, finished_at=? WHERE id=?",
        (
            result["status"],
            result.get("total_extra"),
            result.get("extras_json"),
            result.get("timeline_json"),
            result.get("assignments_json"),
            result.get("permutation_json"),
            result.get("reasons_json"),
            result["input_version"],
            result.get("snapshot_json"),
            result.get("error"),
            result.get("attempts", 0),
            now_iso(),
            job_id,
        ),
    )


def get_job(conn: sqlite3.Connection, job_id: int) -> dict[str, Any] | None:
    row = conn.execute(
        "SELECT * FROM schedule_jobs WHERE id = ?", (job_id,)
    ).fetchone()
    return dict(row) if row else None


def list_jobs(conn: sqlite3.Connection) -> list[dict[str, Any]]:
    rows = conn.execute(
        "SELECT id, status, total_extra, input_version, attempts, created_at, finished_at "
        "FROM schedule_jobs ORDER BY id"
    ).fetchall()
    return [dict(r) for r in rows]
