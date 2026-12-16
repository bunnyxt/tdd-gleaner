"""A rebuildable index of planned slots and per-instance file exports."""

import json
import sqlite3
import uuid
from collections import defaultdict
from contextlib import closing, contextmanager
from pathlib import Path
from typing import Optional

from ..util import parse_aid


_SCHEMA = """
CREATE TABLE IF NOT EXISTS slots (
    fetcher_id TEXT NOT NULL,
    scheduled_at INTEGER NOT NULL,
    PRIMARY KEY (fetcher_id, scheduled_at)
);
CREATE INDEX IF NOT EXISTS slots_by_time ON slots(scheduled_at);
CREATE TABLE IF NOT EXISTS schedules (
    fetcher_id TEXT PRIMARY KEY,
    expression TEXT NOT NULL,
    timezone TEXT NOT NULL,
    ends_at INTEGER
);
CREATE TABLE IF NOT EXISTS runs (
    run_id TEXT PRIMARY KEY,
    fetcher_id TEXT NOT NULL,
    scheduled_at INTEGER,
    started_at INTEGER NOT NULL,
    finished_at INTEGER,
    status TEXT NOT NULL DEFAULT 'running',
    requests INTEGER,
    failed_attempts INTEGER,
    candidates INTEGER,
    locally_queued INTEGER,
    error TEXT,
    directory TEXT
);
CREATE INDEX IF NOT EXISTS runs_by_slot ON runs(fetcher_id, scheduled_at);
CREATE INDEX IF NOT EXISTS runs_by_time ON runs(COALESCE(scheduled_at, started_at));
CREATE TABLE IF NOT EXISTS hits (
    run_id TEXT NOT NULL REFERENCES runs(run_id),
    aid INTEGER NOT NULL,
    locally_queued INTEGER NOT NULL,
    PRIMARY KEY (run_id, aid)
);
CREATE INDEX IF NOT EXISTS hits_by_aid ON hits(aid);
"""


def _aids(path: Path, expected: Optional[int]) -> set:
    if not expected and not path.exists():
        return set()
    with path.open(encoding="utf-8") as stream:
        aids = {parse_aid(json.loads(row)["aid"]) for row in stream}
    if len(aids) != (expected or 0):
        raise ValueError(f"unexpected aid count in {path.name}")
    return aids


def _summary(rows: list) -> dict:
    slots = {(row["fetcher_id"], row["scheduled_at"]) for row in rows
             if row["scheduled_at"] is not None}
    counts = dict.fromkeys(("missing", "pending", "running", "complete", "partial",
                            "failed", "skipped", "timed_out"), 0)
    counts.update(planned=len(slots), manual=0, unique_aids=0)
    for row in rows:
        counts[row["status"]] += 1
        if row["scheduled_at"] is None:
            counts["manual"] += 1
    for field in ("requests", "failed_attempts", "candidates", "locally_queued"):
        counts[field] = sum(row[field] or 0 for row in rows)
    return counts


def _instance_summary(rows: list, next_slot: Optional[int]) -> dict:
    # Compare scheduled sample times. Slow work and manual probes should
    # neither inflate nor shorten the interval between scheduled observations.
    valid = sorted({row["scheduled_at"] for row in rows
                    if row["scheduled_at"] is not None and row["status"] in ("complete", "partial")})
    gaps = (later - earlier for earlier, later in zip(valid, valid[1:]))
    return dict(_summary(rows), next_scheduled_at=next_slot,
                last_valid_at=valid[-1] if valid else None, max_valid_gap_seconds=max(gaps, default=None))


class History:
    """Keep the monitoring index separate from each template's deduplication."""

    def __init__(self, root: Path):
        self.root = root.resolve()
        self.root.mkdir(mode=0o700, parents=True, exist_ok=True)
        with self._connect() as db:
            db.executescript(_SCHEMA)

    @contextmanager
    def _connect(self):
        with closing(sqlite3.connect(self.root / "schedule-history.sqlite", timeout=15)) as db:
            db.row_factory = sqlite3.Row
            db.execute("PRAGMA foreign_keys = ON")
            with db:
                yield db

    def plan(self, slots: list) -> None:
        with self._connect() as db:
            db.executemany("INSERT OR IGNORE INTO slots VALUES (?, ?)", slots)

    def previous_schedules(self):
        """Keep enough of the previous cron settings to account for downtime."""
        with self._connect() as db:
            return db.execute("""
                SELECT s.*, (SELECT MAX(scheduled_at) FROM slots WHERE fetcher_id=s.fetcher_id) AS last_slot
                FROM schedules s
            """).fetchall()

    def replace_upcoming(self, now: int, slots, schedules=()) -> None:
        """Keep elapsed slots and atomically refresh the schedule, including any gaps."""
        with self._connect() as db:
            db.execute("DELETE FROM schedules")
            db.executemany("INSERT INTO schedules VALUES (?, ?, ?, ?)", schedules)
            db.execute("DELETE FROM slots WHERE scheduled_at > ?", (now,))
            db.executemany("""INSERT INTO slots(fetcher_id, scheduled_at) VALUES (?, ?)
                              ON CONFLICT(fetcher_id, scheduled_at) DO NOTHING""", slots)

    def has_run(self, fetcher_id: str, scheduled_at: int) -> bool:
        with self._connect() as db:
            return db.execute("SELECT 1 FROM runs WHERE fetcher_id=? AND scheduled_at=? LIMIT 1",
                              (fetcher_id, scheduled_at)).fetchone() is not None

    def unfinished(self):
        with self._connect() as db:
            return db.execute("""SELECT * FROM runs WHERE status='running'
                                 AND scheduled_at IS NOT NULL""").fetchall()

    def start(self, fetcher_id: str, run_id: str, started: int, scheduled: Optional[int]) -> None:
        with self._connect() as db:
            db.execute("""INSERT INTO runs(fetcher_id, run_id, started_at, scheduled_at)
                          VALUES (?, ?, ?, ?)""", (fetcher_id, run_id, started, scheduled))

    def child_exited(self, fetcher_id, scheduled_at, finished_at, returncode):
        """Only the parent can confirm that its child exited without a result."""
        with self._connect() as db:
            db.execute("""
                UPDATE runs SET status='failed', finished_at=?, error=?
                WHERE fetcher_id=? AND scheduled_at=? AND status='running'
            """, (finished_at, f"interrupted (exit {returncode})", fetcher_id, scheduled_at))

    def record_outcome(self, fetcher_id: str, scheduled_at: int, now: int,
                       status: str, error: str) -> None:
        """Record a scheduler outcome even when a child never reached start()."""
        if status not in ("skipped", "timed_out", "failed") or scheduled_at is None:
            raise ValueError("expected a scheduled skip, timeout or failure")
        with self._connect() as db:
            # The update acquires the write lock before checking for a missing run.
            changed = db.execute("""
                UPDATE runs SET status=?, finished_at=?, error=?
                WHERE fetcher_id=? AND scheduled_at=? AND status='running'
            """, (status, now, error, fetcher_id, scheduled_at))
            if not changed.rowcount:
                db.execute("""
                    INSERT INTO runs(run_id, fetcher_id, scheduled_at, started_at, finished_at, status, error)
                    SELECT ?, ?, ?, ?, ?, ?, ?
                    WHERE NOT EXISTS (SELECT 1 FROM runs WHERE fetcher_id=? AND scheduled_at=?)
                """, (uuid.uuid4().hex, fetcher_id, scheduled_at, now, now, status, error,
                      fetcher_id, scheduled_at))

    def finish(self, manifest: dict, directory: Path) -> None:
        """Index a sealed result, including after an interrupted index update."""
        relative = directory.resolve().relative_to(self.root)
        hits = _aids(directory / "candidates.jsonl", manifest["candidates"])
        queued = _aids(directory / "outbox.jsonl", manifest["locally_queued"])
        if not queued.issubset(hits):
            raise ValueError("outbox contains an unobserved aid")
        run_id = manifest["run_id"]
        values = dict(manifest, directory=str(relative), error=manifest.get("error"))
        with self._connect() as db:
            db.execute("""
                INSERT INTO runs(run_id, fetcher_id, started_at, scheduled_at)
                VALUES (:run_id, :fetcher_id, :started_at, :scheduled_at)
                ON CONFLICT(run_id) DO NOTHING
            """, values)
            changed = db.execute("""
                UPDATE runs SET finished_at=:finished_at, status=:status, requests=:requests,
                    failed_attempts=:failed_attempts, candidates=:candidates,
                    locally_queued=:locally_queued, error=:error, directory=:directory
                WHERE run_id=:run_id AND fetcher_id=:fetcher_id AND started_at=:started_at
                    AND scheduled_at IS :scheduled_at
            """, values)
            if changed.rowcount != 1:
                raise ValueError("run identity mismatch")
            db.execute("DELETE FROM hits WHERE run_id=?", (run_id,))
            db.executemany("INSERT INTO hits VALUES (?, ?, ?)",
                           ((run_id, aid, aid in queued) for aid in hits))

    @staticmethod
    def _history(db, fetcher_id, since, now):
        # An unobserved slot has no run ID. A manual run can never fill it.
        rows = db.execute("""
            WITH events AS (
                SELECT run_id, fetcher_id, scheduled_at FROM runs
                WHERE COALESCE(scheduled_at, started_at) >= :since
                  AND COALESCE(scheduled_at, started_at) < :now
                  AND (:id IS NULL OR fetcher_id=:id)
                UNION ALL
                SELECT NULL, s.fetcher_id, s.scheduled_at FROM slots s
                WHERE s.scheduled_at >= :since AND s.scheduled_at < :now
                  AND (:id IS NULL OR s.fetcher_id=:id)
                  AND NOT EXISTS (SELECT 1 FROM runs r WHERE r.fetcher_id=s.fetcher_id
                                  AND r.scheduled_at=s.scheduled_at)
            )
            SELECT e.fetcher_id, e.scheduled_at, e.run_id, r.started_at, r.finished_at,
                   CASE WHEN e.scheduled_at IS NULL THEN 'manual' ELSE 'scheduled' END AS trigger,
                   COALESCE(r.status, CASE WHEN e.scheduled_at + 60 > :now THEN 'pending'
                                          ELSE 'missing' END) AS status,
                   r.requests, r.failed_attempts, r.candidates, r.locally_queued, r.error, r.directory
            FROM events e LEFT JOIN runs r ON r.run_id=e.run_id
            ORDER BY COALESCE(e.scheduled_at, r.started_at) DESC, e.fetcher_id, e.run_id
        """, {"id": fetcher_id, "since": since, "now": now})
        return [dict(row) for row in rows]

    def history(self, fetcher_id: Optional[str], since: int, now: int) -> list:
        with self._connect() as db:
            return self._history(db, fetcher_id, since, now)

    def status(self, fetcher_id: Optional[str], since: int, now: int) -> dict:
        with self._connect() as db:
            db.execute("BEGIN")
            rows = self._history(db, fetcher_id, since, now)
            by_instance = defaultdict(list)
            for row in rows:
                by_instance[row["fetcher_id"]].append(row)
            upcoming = dict(db.execute("""
                SELECT fetcher_id, MIN(scheduled_at) FROM slots
                WHERE scheduled_at >= :now AND (:id IS NULL OR fetcher_id=:id)
                GROUP BY fetcher_id
            """, {"id": fetcher_id, "now": now}))
            totals = _summary(rows)
            instances = {name: _instance_summary(by_instance[name], upcoming.get(name))
                         for name in sorted(by_instance.keys() | upcoming.keys())}
            unique = set()
            for row in db.execute("""
                SELECT DISTINCT r.fetcher_id, h.aid
                FROM runs r JOIN hits h ON r.run_id=h.run_id
                WHERE COALESCE(r.scheduled_at, r.started_at) >= :since
                  AND COALESCE(r.scheduled_at, r.started_at) < :now
                  AND (:id IS NULL OR r.fetcher_id=:id)
            """, {"id": fetcher_id, "since": since, "now": now}):
                unique.add(row["aid"])
                instances[row["fetcher_id"]]["unique_aids"] += 1
            totals["unique_aids"] = len(unique)
        return dict(since=since, now=now, totals=totals, instances=instances)

    def show(self, run_id: str) -> dict:
        with self._connect() as db:
            row = db.execute("SELECT * FROM runs WHERE run_id=?", (run_id,)).fetchone()
        if row is None:
            raise ValueError("unknown run ID")
        if row["directory"] is None:
            return dict(row)
        path = self.root / row["directory"] / "manifest.json"
        return dict(json.loads(path.read_text(encoding="utf-8")), directory=row["directory"])

    def trace(self, aid) -> list:
        with self._connect() as db:
            return [dict(row, locally_queued=bool(row["locally_queued"])) for row in db.execute("""
                SELECT h.aid, r.fetcher_id, r.run_id, r.started_at, r.scheduled_at,
                       h.locally_queued, r.directory
                FROM hits h JOIN runs r ON r.run_id=h.run_id
                WHERE h.aid=? ORDER BY r.started_at, r.run_id
            """, (parse_aid(aid),))]
