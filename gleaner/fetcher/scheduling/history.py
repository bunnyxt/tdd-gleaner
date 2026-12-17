"""Index scheduled slots, actual runs and candidate observations by fetcher."""

import json
import sqlite3
from collections import Counter, defaultdict
from contextlib import closing, contextmanager
from itertools import chain
from pathlib import Path
from typing import Optional

from ...util import parse_aid


_SCHEMA = """
CREATE TABLE IF NOT EXISTS slots (
    fetcher_id TEXT NOT NULL,
    scheduled_at INTEGER NOT NULL,
    decision TEXT,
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

# Only old manifests can contain multiple fetchers per run. Preserve the
# membership index on upgrades, and create it only when replaying such a batch.
_BATCH_SCHEMA = """
CREATE TABLE IF NOT EXISTS fetcher_runs (
    run_id TEXT NOT NULL REFERENCES runs(run_id),
    fetcher_id TEXT NOT NULL,
    status TEXT NOT NULL,
    requests INTEGER,
    failed_attempts INTEGER,
    candidates INTEGER,
    locally_queued INTEGER,
    error TEXT,
    PRIMARY KEY (run_id, fetcher_id)
);
CREATE INDEX IF NOT EXISTS fetcher_runs_by_id ON fetcher_runs(fetcher_id, run_id);
CREATE TABLE IF NOT EXISTS fetcher_hits (
    run_id TEXT NOT NULL,
    fetcher_id TEXT NOT NULL,
    aid INTEGER NOT NULL,
    locally_queued INTEGER NOT NULL,
    PRIMARY KEY (fetcher_id, run_id, aid),
    FOREIGN KEY (run_id, fetcher_id) REFERENCES fetcher_runs ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS fetcher_hits_by_aid ON fetcher_hits(aid, run_id);
"""


def _has_batches(db) -> bool:
    query = "SELECT 1 FROM sqlite_master WHERE type='table' AND name='fetcher_runs'"
    return db.execute(query).fetchone() is not None


def _observations(path, expected, manifest, members):
    if not expected and not path.exists():
        return set()
    source = manifest.get("runner_id", manifest.get("fetcher_id"))
    run_id = manifest["run_id"]
    # The earliest archives could carry both identifiers in the manifest alone.
    defaults = {}
    if members is None and "template" not in manifest:
        defaults = {"fetcher_id": source, "run_id": run_id}
    owners = {source} if members is None else members
    pairs = set()
    with path.open(encoding="utf-8") as stream:
        for line in stream:
            row = json.loads(line)
            meta = {**defaults, **row.get("metadata", {})}
            owner = meta.get("fetcher_id")
            if (owner not in owners or meta.get("run_id") != run_id
                    or meta.get("runner_id") != manifest.get("runner_id")):
                raise ValueError(f"unexpected observation identity in {path.name}")
            pair = owner, parse_aid(row["aid"])
            if pair in pairs:
                raise ValueError(f"duplicate observation in {path.name}")
            pairs.add(pair)
    if len(pairs) != (expected or 0):
        raise ValueError(f"unexpected aid count in {path.name}")
    return pairs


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
            # Older indexes only stored the time. Keep their runs and slot keys.
            if not self._has_decisions(db):
                db.execute("BEGIN IMMEDIATE")
                if not self._has_decisions(db):
                    db.execute("ALTER TABLE slots ADD COLUMN decision TEXT")
            db.execute("""CREATE INDEX IF NOT EXISTS pending_slots ON slots(scheduled_at)
                          WHERE decision='pending'""")

    @staticmethod
    def _has_decisions(db):
        return any(row["name"] == "decision" for row in db.execute("PRAGMA table_info(slots)"))

    @contextmanager
    def _connect(self):
        with closing(sqlite3.connect(self.root / "schedule-history.sqlite", timeout=15)) as db:
            db.row_factory = sqlite3.Row
            db.execute("PRAGMA foreign_keys = ON")
            with db:
                yield db

    @staticmethod
    def _write_slots(db, rows):
        # A pending slot can be resolved once. Never overwrite a prior decision.
        db.executemany("""
            INSERT INTO slots(fetcher_id, scheduled_at, decision) VALUES (?, ?, ?)
            ON CONFLICT(fetcher_id, scheduled_at) DO UPDATE SET decision=excluded.decision
            WHERE slots.decision='pending'
        """, rows)

    def plan(self, slots, *, skipped=(), missed=()) -> None:
        """Publish crossed slots and the next pending slot in one transaction."""
        with self._connect() as db:
            self._write_slots(db, chain(skipped, ((name, due, None) for name, due in missed),
                                        ((name, due, "pending") for name, due in slots)))

    def end_session(self):
        """An unstarted slot is no longer waiting once its scheduler exits."""
        with self._connect() as db:
            db.execute("UPDATE slots SET decision=NULL WHERE decision='pending'")

    def previous_schedules(self):
        """Keep enough of the previous schedule settings to account for downtime."""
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
            db.execute("UPDATE slots SET decision=NULL WHERE decision='pending'")
            db.execute("DELETE FROM slots WHERE scheduled_at > ? AND decision IS NULL", (now,))
            self._write_slots(db, ((name, due, "pending" if due is not None and due > now else None)
                                   for name, due in slots))

    def decided(self, fetcher_id: str, scheduled_at: int) -> bool:
        with self._connect() as db:
            return db.execute("""
                SELECT 1 FROM runs WHERE fetcher_id=?1 AND scheduled_at=?2
                UNION ALL
                SELECT 1 FROM slots WHERE fetcher_id=?1 AND scheduled_at=?2
                  AND decision IN ('previous_pending', 'previous_running')
                LIMIT 1
            """, (fetcher_id, scheduled_at)).fetchone() is not None

    def unfinished(self):
        with self._connect() as db:
            return db.execute("""SELECT * FROM runs WHERE status='running'
                                 AND scheduled_at IS NOT NULL""").fetchall()

    def start(self, fetcher_id: str, run_id: str, started: int, scheduled: Optional[int]) -> None:
        with self._connect() as db:
            db.execute("""INSERT INTO runs(fetcher_id, run_id, started_at, scheduled_at)
                          VALUES (?, ?, ?, ?)""", (fetcher_id, run_id, started, scheduled))
            if scheduled is not None:
                db.execute("""UPDATE slots SET decision=NULL
                              WHERE fetcher_id=? AND scheduled_at=? AND decision='pending'""",
                           (fetcher_id, scheduled))

    def interrupted(self, run_id, now, requests, failed_attempts):
        """Manual runs have no scheduled slot. Close only the interrupted run."""
        with self._connect() as db:
            db.execute("""UPDATE runs SET status='failed', finished_at=?, error='interrupted',
                          requests=?, failed_attempts=? WHERE run_id=? AND status='running'""",
                       (now, requests, failed_attempts, run_id))

    def record_outcome(self, fetcher_id: str, scheduled_at: int, now: int,
                       status: str, error: str) -> None:
        """Close a reserved run without overwriting a finished result."""
        if status not in ("timed_out", "failed") or scheduled_at is None:
            raise ValueError("expected a scheduled timeout or failure")
        with self._connect() as db:
            db.execute("""
                UPDATE runs SET status=?, finished_at=?, error=?
                WHERE fetcher_id=? AND scheduled_at=? AND status='running'
            """, (status, now, error, fetcher_id, scheduled_at))

    def finish(self, manifest: dict, directory: Path) -> None:
        """Index a sealed result, including after an interrupted index update."""
        relative = directory.resolve().relative_to(self.root)
        run_id = manifest["run_id"]
        source = manifest.get("runner_id", manifest.get("fetcher_id"))
        fetchers = manifest.get("fetchers")
        if (not source or manifest.get("fetcher_id", source) != source
                or (fetchers is not None and "runner_id" not in manifest)):
            raise ValueError("run identity mismatch")
        owners = {f["fetcher_id"] for f in fetchers} if fetchers is not None else None
        if owners is not None and len(owners) != len(fetchers):
            raise ValueError("duplicate fetcher in run")
        hits = _observations(directory / "candidates.jsonl", manifest["candidates"], manifest, owners)
        queued = _observations(directory / "outbox.jsonl", manifest["locally_queued"], manifest, owners)
        if not queued.issubset(hits):
            raise ValueError("outbox contains an unobserved aid")
        if fetchers:
            for field, pairs in (("candidates", hits), ("locally_queued", queued)):
                counts = Counter(owner for owner, _ in pairs)
                if any(counts[f["fetcher_id"]] != (f[field] or 0) for f in fetchers):
                    raise ValueError(f"unexpected {field} count for fetcher")
        values = dict(manifest, fetcher_id=source, directory=str(relative), error=manifest.get("error"))
        with self._connect() as db:
            if fetchers is not None:
                db.executescript(_BATCH_SCHEMA)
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
            observed = {aid for _, aid in hits}
            exported = {aid for _, aid in queued}
            db.executemany("INSERT INTO hits VALUES (?, ?, ?)",
                           ((run_id, aid, aid in exported) for aid in observed))
            if fetchers is not None:
                db.execute("DELETE FROM fetcher_runs WHERE run_id=?", (run_id,))
                db.executemany("""
                    INSERT INTO fetcher_runs VALUES (:run_id, :fetcher_id, :status, :requests,
                        :failed_attempts, :candidates, :locally_queued, :error)
                """, (dict(f, run_id=run_id, error=f.get("error")) for f in fetchers))
                db.executemany("INSERT INTO fetcher_hits VALUES (?, ?, ?, ?)",
                               ((run_id, owner, aid, (owner, aid) in queued) for owner, aid in hits))

    @staticmethod
    def _history(db, fetcher_id, since, now):
        # An unobserved slot has no run ID. A manual run can never fill it.
        rows = db.execute("""
            WITH events AS (
                SELECT run_id, fetcher_id, scheduled_at, NULL AS decision FROM runs
                WHERE COALESCE(scheduled_at, started_at) >= :since
                  AND COALESCE(scheduled_at, started_at) < :now
                  AND (:id IS NULL OR fetcher_id=:id)
                UNION ALL
                SELECT NULL, s.fetcher_id, s.scheduled_at, s.decision FROM slots s
                WHERE s.scheduled_at >= :since AND s.scheduled_at < :now
                  AND (:id IS NULL OR s.fetcher_id=:id)
                  AND NOT EXISTS (SELECT 1 FROM runs r WHERE r.fetcher_id=s.fetcher_id
                                  AND r.scheduled_at=s.scheduled_at)
            )
            SELECT e.fetcher_id, e.scheduled_at, e.run_id, r.started_at, r.finished_at,
                   CASE WHEN e.scheduled_at IS NULL THEN 'manual' ELSE 'scheduled' END AS trigger,
                   COALESCE(r.status, CASE WHEN e.decision='pending' THEN 'pending'
                                           WHEN e.decision IS NULL THEN 'missing'
                                           ELSE 'skipped' END) AS status,
                   NULLIF(e.decision, 'pending') AS skip_reason,
                   r.requests, r.failed_attempts, r.candidates, r.locally_queued, r.error, r.directory
            FROM events e LEFT JOIN runs r ON r.run_id=e.run_id
            ORDER BY COALESCE(e.scheduled_at, r.started_at) DESC, e.fetcher_id, e.run_id
        """, {"id": fetcher_id, "since": since, "now": now})
        result = [dict(row) for row in rows]
        # Global reports count each old group once. Only a per-source query
        # includes the group's recorded observations for that specific member.
        if fetcher_id is not None and _has_batches(db):
            members = db.execute("""
                SELECT f.*, r.fetcher_id AS runner_id, r.scheduled_at, r.started_at, r.finished_at,
                       CASE WHEN r.scheduled_at IS NULL THEN 'manual' ELSE 'scheduled' END AS trigger,
                       NULL AS skip_reason, r.directory
                FROM fetcher_runs f JOIN runs r USING (run_id)
                WHERE f.fetcher_id=? AND r.fetcher_id<>f.fetcher_id
                  AND COALESCE(r.scheduled_at, r.started_at) >= ?
                  AND COALESCE(r.scheduled_at, r.started_at) < ?
            """, (fetcher_id, since, now))

            def order(row):
                timestamp = row["scheduled_at"] if row["scheduled_at"] is not None else row["started_at"]
                return -timestamp, row["run_id"] or ""

            result.extend(dict(row) for row in members)
            result.sort(key=order)
        return result

    def history(self, fetcher_id: Optional[str], since: int, now: int) -> list:
        with self._connect() as db:
            db.execute("BEGIN")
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
            if fetcher_id in instances and _has_batches(db):
                unique.update(row[0] for row in db.execute("""
                    SELECT h.aid FROM fetcher_hits h JOIN runs r USING (run_id)
                    WHERE h.fetcher_id=? AND r.fetcher_id<>h.fetcher_id
                      AND COALESCE(r.scheduled_at, r.started_at) >= ?
                      AND COALESCE(r.scheduled_at, r.started_at) < ?
                """, (fetcher_id, since, now)))
                instances[fetcher_id]["unique_aids"] = len(unique)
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
        aid = parse_aid(aid)
        with self._connect() as db:
            db.execute("BEGIN")
            members = defaultdict(list)
            if _has_batches(db):
                for row in db.execute("""
                    SELECT run_id, fetcher_id, locally_queued FROM fetcher_hits
                    WHERE aid=? ORDER BY fetcher_id
                """, (aid,)):
                    members[row["run_id"]].append(row)
            results = []
            for row in db.execute("""
                SELECT h.aid, r.fetcher_id, r.run_id, r.started_at, r.scheduled_at,
                       h.locally_queued, r.directory
                FROM hits h JOIN runs r ON r.run_id=h.run_id
                WHERE h.aid=? ORDER BY r.started_at, r.run_id
            """, (aid,)):
                if row["run_id"] in members:
                    results.extend(dict(row, runner_id=row["fetcher_id"], fetcher_id=member["fetcher_id"],
                                        locally_queued=bool(member["locally_queued"]))
                                   for member in members[row["run_id"]])
                else:
                    results.append(dict(row, locally_queued=bool(row["locally_queued"])))
            return results
