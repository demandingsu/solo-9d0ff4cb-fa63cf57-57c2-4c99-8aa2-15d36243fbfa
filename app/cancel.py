"""Process-wide cancellation signals for in-flight schedule searches.

Each committed data mutation (cue replacement, change insert/update/delete)
bumps the data version in SQLite **and** advances a local generation counter.
A worker running a long exhaustive ``solve`` for an older snapshot passes the
generation captured at its round start into the search; whenever the counter
moves, the search aborts early with :class:`SearchCancelled` so the worker can
restart against the freshly saved durations instead of burning CPU on a result
that would be discarded anyway.

The counter is intentionally in-memory: it only ever shortens a running
search. After a process restart every unfinished job is picked up again from
the database and solved from scratch, so no signal needs to survive a restart.
"""
from __future__ import annotations

import threading


class CancelController:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._generation = 0

    def bump(self) -> int:
        with self._lock:
            self._generation += 1
            return self._generation

    def current(self) -> int:
        with self._lock:
            return self._generation

    def is_cancelled(self, generation: int) -> bool:
        with self._lock:
            return generation != self._generation


# Single process-wide instance; the API process runs one worker thread.
controller = CancelController()
