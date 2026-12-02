"""Background worker that runs pending schedule jobs off the request thread.

Concurrency model
-----------------
* PATCH/PUT/POST/DELETE endpoints only take the process write lock for the
  short SQLite transaction, never while a search runs, so durations can be
  saved while a job is on its first calculation *or* any recalculation.
* Every data mutation bumps both the SQLite version and the in-memory
  generation in :mod:`app.cancel`. A search running for an older snapshot
  polls that generation and aborts early with ``SearchCancelled`` instead of
  finishing a result that is already obsolete.
* The worker then restarts the search against the newest saved data. The
  number of calculation rounds per job is capped (``REHEARSAL_MAX_ROUNDS``).
  When the cap is reached without a conclusion for the current data the job
  ends in the persisted ``reschedule`` state with a hint to re-submit, and the
  worker moves on to the next job.
* A result is only written after a version re-check taken under the same lock
  as the data mutations, so feasible and infeasible conclusions always match
  the durations saved at commit time. A change landing later is reported via
  the ``stale`` flag and a re-schedule hint on GET.
"""
from __future__ import annotations

import json
import logging
import os
import threading
import time

from . import database as db
from .cancel import controller
from .scheduler import SearchCancelled, solve

logger = logging.getLogger("rehearsal.worker")
POLL_INTERVAL = float(os.environ.get("REHEARSAL_POLL_INTERVAL", "0.1"))
# Extra artificial latency per job (seconds) so concurrent updates can be
# demonstrated deterministically; 0 in normal operation.
JOB_DELAY = float(os.environ.get("REHEARSAL_JOB_DELAY", "0"))
# Maximum calculation rounds for a single job. Each duration change while the
# job is active invalidates the running round and starts another one; when the
# cap is hit the job terminates with a persisted re-schedule hint.
MAX_ROUNDS = int(os.environ.get("REHEARSAL_MAX_ROUNDS", "3"))


def _load_snapshot(
    conn,
) -> tuple[list[dict], list[dict], int, str]:
    cues = db.list_cues(conn)
    changes = db.list_changes(conn)
    version = db.get_version(conn)
    snapshot = json.dumps(
        {"version": version, "cues": cues, "changes": changes},
        ensure_ascii=False,
    )
    return cues, changes, version, snapshot


def _reschedule_payload(attempts: int) -> list[str]:
    return [
        f"排程期间试穿时长被反复修改，本任务已达到单任务最大计算轮数"
        f"（{MAX_ROUNDS} 轮，实际执行 {attempts} 轮），始终无法针对当前已保存的"
        "时长给出结论。任务已结束，请稍后调用 POST /api/schedules 重新排程；"
        "后续排程任务不受影响，继续按序处理。"
    ]


def _run_job(job_id: int) -> None:
    with db.write_lock(), db.connect() as conn:
        db.mark_running(conn, job_id)
        # Rounds already spent survive restarts: a job left "running" by a
        # crashed process is reclaimed with its attempt counter intact.
        attempts = db.get_attempts(conn, job_id)
        conn.commit()

    while True:
        with db.write_lock(), db.connect() as conn:
            cues, changes, version, snapshot = _load_snapshot(conn)
            attempts += 1
            db.set_attempts(conn, job_id, attempts)
            conn.commit()
        # Generation captured after the snapshot: any mutation committed from
        # here on invalidates this round.
        generation = controller.current()

        if JOB_DELAY:
            time.sleep(JOB_DELAY)

        try:
            result = solve(
                cues,
                changes,
                is_cancelled=lambda: controller.is_cancelled(generation),
            )
        except SearchCancelled:
            logger.info("job %s round %s cancelled by newer data", job_id, attempts)
            if attempts >= MAX_ROUNDS:
                _finish_reschedule(job_id, attempts, version, snapshot)
                return
            continue

        # Re-check under the write lock so no mutation can land between the
        # version comparison and the commit of the result.
        with db.write_lock(), db.connect() as conn:
            current_version = db.get_version(conn)
            if current_version != version:
                if attempts >= MAX_ROUNDS:
                    _finish_reschedule(job_id, attempts, version, snapshot)
                    return
                continue
            payload = {
                "status": result["status"],
                "total_extra": result["total_extra"],
                "extras_json": json.dumps(result["extras"], ensure_ascii=False),
                "timeline_json": json.dumps(result["timeline"], ensure_ascii=False),
                "assignments_json": json.dumps(
                    result["assignments"], ensure_ascii=False
                ),
                "permutation_json": json.dumps(result["permutation"]),
                "reasons_json": json.dumps(result["reasons"], ensure_ascii=False),
                "input_version": version,
                "snapshot_json": snapshot,
                "error": None,
                "attempts": attempts,
            }
            db.save_job_result(conn, job_id, payload)
            conn.commit()
        return


def _finish_reschedule(
    job_id: int, attempts: int, version: int, snapshot: str
) -> None:
    with db.write_lock(), db.connect() as conn:
        db.mark_reschedule(
            conn,
            job_id,
            attempts=attempts,
            input_version=version,
            snapshot=snapshot,
            reasons=_reschedule_payload(attempts),
        )
        conn.commit()
    logger.warning(
        "job %s hit round cap %s; marked reschedule", job_id, MAX_ROUNDS
    )


def worker_loop() -> None:
    while True:
        try:
            with db.write_lock(), db.connect() as conn:
                row = conn.execute(
                    "SELECT id FROM schedule_jobs "
                    "WHERE status IN ('pending', 'running') ORDER BY id LIMIT 1"
                ).fetchone()
                job_id = row["id"] if row else None
                conn.commit()
            if job_id is None:
                time.sleep(POLL_INTERVAL)
                continue
            _run_job(job_id)
        except Exception:  # pragma: no cover - defensive, keep worker alive
            logger.exception("schedule worker iteration failed")
            time.sleep(POLL_INTERVAL)


def start_worker() -> threading.Thread:
    thread = threading.Thread(target=worker_loop, name="schedule-worker", daemon=True)
    thread.start()
    return thread
