"""Index scheduled slots, actual runs and candidate observations by instance."""

import json
import sqlite3
from collections import Counter, defaultdict
from contextlib import closing, contextmanager
from itertools import chain
from pathlib import Path
from typing import Optional

from ...util import canonical_json, parse_aid, sha256_bytes
from .. import delivery


_SCHEMA = """
CREATE TABLE IF NOT EXISTS slots (
    instance_id TEXT NOT NULL,
    scheduled_at INTEGER NOT NULL,
    decision TEXT,
    PRIMARY KEY (instance_id, scheduled_at)
);
CREATE INDEX IF NOT EXISTS slots_by_time ON slots(scheduled_at);
CREATE INDEX IF NOT EXISTS pending_slots ON slots(scheduled_at) WHERE decision='pending';
CREATE TABLE IF NOT EXISTS schedules (
    instance_id TEXT PRIMARY KEY,
    expression TEXT NOT NULL,
    timezone TEXT NOT NULL,
    ends_at INTEGER
);
CREATE TABLE IF NOT EXISTS runs (
    run_id TEXT PRIMARY KEY,
    instance_id TEXT NOT NULL,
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
CREATE INDEX IF NOT EXISTS runs_by_slot ON runs(instance_id, scheduled_at);
CREATE INDEX IF NOT EXISTS runs_by_time ON runs(COALESCE(scheduled_at, started_at));
CREATE TABLE IF NOT EXISTS hits (
    run_id TEXT NOT NULL REFERENCES runs(run_id),
    aid INTEGER NOT NULL,
    locally_queued INTEGER NOT NULL,
    PRIMARY KEY (run_id, aid)
);
CREATE INDEX IF NOT EXISTS hits_by_aid ON hits(aid);
CREATE TABLE IF NOT EXISTS delivery_target (
    id INTEGER PRIMARY KEY CHECK (id=1),
    fingerprint TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS deliveries (
    run_id TEXT NOT NULL REFERENCES runs(run_id),
    chunk INTEGER NOT NULL,
    request_key TEXT NOT NULL UNIQUE,
    items INTEGER NOT NULL,
    body BLOB,
    status TEXT NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    next_attempt_at INTEGER,
    last_attempt_at INTEGER,
    last_error TEXT,
    request_id INTEGER,
    response TEXT,
    PRIMARY KEY (run_id, chunk)
);
CREATE INDEX IF NOT EXISTS pending_deliveries ON deliveries(next_attempt_at) WHERE status='pending';
"""

# Only old manifests can contain multiple instances per run. Preserve the
# membership index on upgrades, and create it only when replaying such a batch.
_BATCH_SCHEMA = """
CREATE TABLE IF NOT EXISTS fetcher_runs (
    run_id TEXT NOT NULL REFERENCES runs(run_id),
    instance_id TEXT NOT NULL,
    status TEXT NOT NULL,
    requests INTEGER,
    failed_attempts INTEGER,
    candidates INTEGER,
    locally_queued INTEGER,
    error TEXT,
    PRIMARY KEY (run_id, instance_id)
);
CREATE INDEX IF NOT EXISTS fetcher_runs_by_id ON fetcher_runs(instance_id, run_id);
CREATE TABLE IF NOT EXISTS fetcher_hits (
    run_id TEXT NOT NULL,
    instance_id TEXT NOT NULL,
    aid INTEGER NOT NULL,
    locally_queued INTEGER NOT NULL,
    PRIMARY KEY (instance_id, run_id, aid),
    FOREIGN KEY (run_id, instance_id) REFERENCES fetcher_runs ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS fetcher_hits_by_aid ON fetcher_hits(aid, run_id);
"""


def _has_batches(db) -> bool:
    query = "SELECT 1 FROM sqlite_master WHERE type='table' AND name='fetcher_runs'"
    return db.execute(query).fetchone() is not None


def _instance_fields(record):
    """Read an archived identity without altering the original."""
    values = dict(record)
    if "fetcher_id" in values:
        original = values.pop("fetcher_id")
        if values.setdefault("instance_id", original) != original:
            raise ValueError("run identity mismatch")
    return values


def _observations(path, expected, manifest, members, outbox=None):
    if not expected and not path.exists():
        return set()
    source = manifest.get("runner_id", manifest.get("instance_id"))
    run_id = manifest["run_id"]
    # The earliest archives could carry both identifiers in the manifest alone.
    defaults = {}
    if members is None and "template" not in manifest:
        defaults = {"instance_id": source, "run_id": run_id}
    owners = {source} if members is None else members
    pairs = set()
    with path.open(encoding="utf-8") as stream:
        for line in stream:
            row = json.loads(line)
            meta = {**defaults, **_instance_fields(row.get("metadata", {}))}
            owner = meta.get("instance_id")
            if (owner not in owners or meta.get("run_id") != run_id
                    or meta.get("runner_id") != manifest.get("runner_id")):
                raise ValueError(f"unexpected observation identity in {path.name}")
            pair = owner, parse_aid(row["aid"])
            if pair in pairs:
                raise ValueError(f"duplicate observation in {path.name}")
            pairs.add(pair)
            if outbox is not None:
                outbox.append(row)
    if len(pairs) != (expected or 0):
        raise ValueError(f"unexpected aid count in {path.name}")
    return pairs


def _summary(rows: list) -> dict:
    slots = {(row["instance_id"], row["scheduled_at"]) for row in rows
             if row["scheduled_at"] is not None}
    counts = dict.fromkeys(("missing", "pending", "running", "complete", "partial",
                            "failed", "skipped", "timed_out"), 0)
    counts.update(planned=len(slots), manual=0, unique_aids=0)
    for row in rows:
        counts[row["status"]] += 1
        if row["scheduled_at"] is None:
            counts["manual"] += 1
    for field in ("requests", "failed_attempts", "candidates", "locally_queued",
                  "submitted", "delivery_pending", "delivery_failed"):
        counts[field] = sum(row.get(field) or 0 for row in rows)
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
            self._upgrade(db)
            db.executescript(_SCHEMA)

    @staticmethod
    def _upgrade(db):
        """Rename old index columns together, keeping IDs and sealed files intact."""
        def columns(table):
            return {row["name"] for row in db.execute(f"PRAGMA table_info({table})")}

        slots = columns("slots")
        if not slots or {"decision", "instance_id"} <= slots:
            return
        db.execute("BEGIN IMMEDIATE")
        # A concurrent process might have upgraded the index while we waited.
        for table in ("slots", "schedules", "runs", "fetcher_runs", "fetcher_hits"):
            if "fetcher_id" in columns(table):
                db.execute(f"ALTER TABLE {table} RENAME COLUMN fetcher_id TO instance_id")
        if "decision" not in columns("slots"):
            db.execute("ALTER TABLE slots ADD COLUMN decision TEXT")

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
            INSERT INTO slots(instance_id, scheduled_at, decision) VALUES (?, ?, ?)
            ON CONFLICT(instance_id, scheduled_at) DO UPDATE SET decision=excluded.decision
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
                SELECT s.instance_id, s.expression, s.timezone, s.ends_at,
                       (SELECT MAX(scheduled_at) FROM slots WHERE instance_id=s.instance_id) AS last_slot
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

    def decided(self, instance_id: str, scheduled_at: int) -> bool:
        with self._connect() as db:
            return db.execute("""
                SELECT 1 FROM runs WHERE instance_id=?1 AND scheduled_at=?2
                UNION ALL
                SELECT 1 FROM slots WHERE instance_id=?1 AND scheduled_at=?2
                  AND decision IN ('previous_pending', 'previous_running')
                LIMIT 1
            """, (instance_id, scheduled_at)).fetchone() is not None

    def unfinished(self):
        with self._connect() as db:
            rows = db.execute("SELECT * FROM runs WHERE status='running' AND scheduled_at IS NOT NULL")
            return rows.fetchall()

    def bind_checker(self, url):
        """Manual runs and the scheduler must agree before claiming any local exports."""
        fingerprint = sha256_bytes(url.encode()) if url else None
        with self._connect() as db:
            if fingerprint:
                db.execute("INSERT OR IGNORE INTO delivery_target VALUES (1, ?)", (fingerprint,))
            target = db.execute("SELECT fingerprint FROM delivery_target").fetchone()
            if target and target[0] != fingerprint:
                raise ValueError("set the original GLEANER_CHECKER_URL for this runtime or use a separate root")

    def unpublished_instances(self):
        with self._connect() as db:
            return [r[0] for r in db.execute("SELECT DISTINCT instance_id FROM runs WHERE directory IS NULL")]

    def start(self, instance_id: str, run_id: str, started: int, scheduled: Optional[int]) -> None:
        with self._connect() as db:
            db.execute("""INSERT INTO runs(instance_id, run_id, started_at, scheduled_at)
                          VALUES (?, ?, ?, ?)""", (instance_id, run_id, started, scheduled))
            if scheduled is not None:
                db.execute("""UPDATE slots SET decision=NULL
                              WHERE instance_id=? AND scheduled_at=? AND decision='pending'""",
                           (instance_id, scheduled))

    def interrupted(self, run_id, now, requests, failed_attempts):
        """Manual runs have no scheduled slot. Close only the interrupted run."""
        with self._connect() as db:
            db.execute("""UPDATE runs SET status='failed', finished_at=?, error='interrupted',
                          requests=?, failed_attempts=? WHERE run_id=? AND status='running'""",
                       (now, requests, failed_attempts, run_id))

    def record_outcome(self, instance_id: str, scheduled_at: int, now: int,
                       status: str, error: str) -> None:
        """Close a reserved run without overwriting a finished result."""
        if status not in ("timed_out", "failed") or scheduled_at is None:
            raise ValueError("expected a scheduled timeout or failure")
        with self._connect() as db:
            db.execute("""
                UPDATE runs SET status=?, finished_at=?, error=?
                WHERE instance_id=? AND scheduled_at=? AND status='running'
            """, (status, now, error, instance_id, scheduled_at))

    def finish(self, manifest: dict, directory: Path) -> None:
        """Index a sealed result, including after an interrupted index update."""
        relative = directory.resolve().relative_to(self.root)
        manifest = _instance_fields(manifest)
        run_id = manifest["run_id"]
        source = manifest.get("runner_id", manifest.get("instance_id"))
        members = manifest.get("fetchers")
        if (not source or manifest.get("instance_id", source) != source
                or (members is not None and "runner_id" not in manifest)):
            raise ValueError("run identity mismatch")
        if members is not None:
            members = [_instance_fields(item) for item in members]
        owners = {f["instance_id"] for f in members} if members is not None else None
        if owners is not None and len(owners) != len(members):
            raise ValueError("duplicate instance in run")
        hits = _observations(directory / "candidates.jsonl", manifest["candidates"], manifest, owners)
        # Replay the original opt-in even when the publisher has restarted.
        outbox = [] if manifest.get("delivery_enabled") and members is None else None
        queued = _observations(directory / "outbox.jsonl", manifest["locally_queued"], manifest, owners, outbox)
        if not queued.issubset(hits):
            raise ValueError("outbox contains an unobserved aid")
        requests = list(delivery.chunks(manifest, outbox)) if outbox else []
        if members:
            for field, pairs in (("candidates", hits), ("locally_queued", queued)):
                counts = Counter(owner for owner, _ in pairs)
                if any(counts[f["instance_id"]] != (f[field] or 0) for f in members):
                    raise ValueError(f"unexpected {field} count for instance")
        values = dict(manifest, instance_id=source, directory=str(relative), error=manifest.get("error"))
        with self._connect() as db:
            if members is not None:
                db.executescript(_BATCH_SCHEMA)
            db.execute("""
                INSERT INTO runs(run_id, instance_id, started_at, scheduled_at)
                VALUES (:run_id, :instance_id, :started_at, :scheduled_at)
                ON CONFLICT(run_id) DO NOTHING
            """, values)
            changed = db.execute("""
                UPDATE runs SET finished_at=:finished_at, status=:status, requests=:requests,
                    failed_attempts=:failed_attempts, candidates=:candidates,
                    locally_queued=:locally_queued, error=:error, directory=:directory
                WHERE run_id=:run_id AND instance_id=:instance_id AND started_at=:started_at
                    AND scheduled_at IS :scheduled_at
            """, values)
            if changed.rowcount != 1:
                raise ValueError("run identity mismatch")
            db.execute("DELETE FROM hits WHERE run_id=?", (run_id,))
            observed = {aid for _, aid in hits}
            exported = {aid for _, aid in queued}
            db.executemany("INSERT INTO hits VALUES (?, ?, ?)",
                           ((run_id, aid, aid in exported) for aid in observed))
            for number, key, count, body in requests:
                oversized = len(body) > delivery.MAX_BODY
                db.execute("""
                    INSERT INTO deliveries(run_id, chunk, request_key, items, body, status, next_attempt_at, last_error)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(run_id, chunk) DO NOTHING
                """, (run_id, number, key, count, body, "failed" if oversized else "pending",
                      None if oversized else manifest["finished_at"], "item exceeds Checker limit" if oversized else None))
            if members is not None:
                db.execute("DELETE FROM fetcher_runs WHERE run_id=?", (run_id,))
                db.executemany("""
                    INSERT INTO fetcher_runs VALUES (:run_id, :instance_id, :status, :requests,
                        :failed_attempts, :candidates, :locally_queued, :error)
                """, (dict(f, run_id=run_id, error=f.get("error")) for f in members))
                db.executemany("INSERT INTO fetcher_hits VALUES (?, ?, ?, ?)",
                               ((run_id, owner, aid, (owner, aid) in queued) for owner, aid in hits))

    def next_delivery(self, now):
        with self._connect() as db:
            return db.execute("""
                SELECT request_key, items, body, attempts FROM deliveries
                WHERE status='pending' AND next_attempt_at <= ? ORDER BY next_attempt_at, rowid LIMIT 1
            """, (now,)).fetchone()

    def record_delivery(self, key, now, receipt, error, retry_at):
        status = "delivered" if receipt else ("pending" if retry_at is not None else "failed")
        with self._connect() as db:
            db.execute("""
                UPDATE deliveries SET status=?, attempts=attempts+1, last_attempt_at=?, last_error=?,
                    next_attempt_at=?, request_id=?, response=?, body=CASE WHEN ? THEN NULL ELSE body END
                WHERE request_key=? AND status='pending'
            """, (status, now, error, retry_at, receipt["request_id"] if receipt else None,
                  canonical_json(receipt) if receipt else None, bool(receipt), key))

    @staticmethod
    def _history(db, instance_id, since, now):
        # An unobserved slot has no run ID. A manual run can never fill it.
        rows = db.execute("""
            WITH events AS (
                SELECT run_id, instance_id, scheduled_at, NULL AS decision FROM runs
                WHERE COALESCE(scheduled_at, started_at) >= :since
                  AND COALESCE(scheduled_at, started_at) < :now
                  AND (:id IS NULL OR instance_id=:id)
                UNION ALL
                SELECT NULL, s.instance_id, s.scheduled_at, s.decision FROM slots s
                WHERE s.scheduled_at >= :since AND s.scheduled_at < :now
                  AND (:id IS NULL OR s.instance_id=:id)
                  AND NOT EXISTS (SELECT 1 FROM runs r WHERE r.instance_id=s.instance_id
                                  AND r.scheduled_at=s.scheduled_at)
            )
            SELECT e.instance_id, e.scheduled_at, e.run_id, r.started_at, r.finished_at,
                   CASE WHEN e.scheduled_at IS NULL THEN 'manual' ELSE 'scheduled' END AS trigger,
                   COALESCE(r.status, CASE WHEN e.decision='pending' THEN 'pending'
                                           WHEN e.decision IS NULL THEN 'missing'
                                           ELSE 'skipped' END) AS status,
                   NULLIF(e.decision, 'pending') AS skip_reason,
                   r.requests, r.failed_attempts, r.candidates, r.locally_queued, r.error, r.directory,
                   (SELECT COALESCE(SUM(items),0) FROM deliveries
                    WHERE run_id=e.run_id AND status='delivered') AS submitted,
                   (SELECT COALESCE(SUM(items),0) FROM deliveries
                    WHERE run_id=e.run_id AND status='pending') AS delivery_pending,
                   (SELECT COALESCE(SUM(items),0) FROM deliveries
                    WHERE run_id=e.run_id AND status='failed') AS delivery_failed
            FROM events e LEFT JOIN runs r ON r.run_id=e.run_id
            ORDER BY COALESCE(e.scheduled_at, r.started_at) DESC, e.instance_id, e.run_id
        """, {"id": instance_id, "since": since, "now": now})
        result = [dict(row) for row in rows]
        # Global reports count each old group once. Only a per-source query
        # includes the group's recorded observations for that specific member.
        if instance_id is not None and _has_batches(db):
            members = db.execute("""
                SELECT f.*, r.instance_id AS runner_id, r.scheduled_at, r.started_at, r.finished_at,
                       CASE WHEN r.scheduled_at IS NULL THEN 'manual' ELSE 'scheduled' END AS trigger,
                       NULL AS skip_reason, r.directory
                FROM fetcher_runs f JOIN runs r USING (run_id)
                WHERE f.instance_id=? AND r.instance_id<>f.instance_id
                  AND COALESCE(r.scheduled_at, r.started_at) >= ?
                  AND COALESCE(r.scheduled_at, r.started_at) < ?
            """, (instance_id, since, now))

            def order(row):
                timestamp = row["scheduled_at"] if row["scheduled_at"] is not None else row["started_at"]
                return -timestamp, row["run_id"] or ""

            result.extend(dict(row) for row in members)
            result.sort(key=order)
        return result

    def history(self, instance_id: Optional[str], since: int, now: int) -> list:
        with self._connect() as db:
            db.execute("BEGIN")
            return self._history(db, instance_id, since, now)

    def status(self, instance_id: Optional[str], since: int, now: int) -> dict:
        with self._connect() as db:
            db.execute("BEGIN")
            rows = self._history(db, instance_id, since, now)
            by_instance = defaultdict(list)
            for row in rows:
                by_instance[row["instance_id"]].append(row)
            upcoming = dict(db.execute("""
                SELECT instance_id, MIN(scheduled_at) FROM slots
                WHERE scheduled_at >= :now AND (:id IS NULL OR instance_id=:id)
                GROUP BY instance_id
            """, {"id": instance_id, "now": now}))
            totals = _summary(rows)
            instances = {name: _instance_summary(by_instance[name], upcoming.get(name))
                         for name in sorted(by_instance.keys() | upcoming.keys())}
            unique = set()
            for row in db.execute("""
                SELECT DISTINCT r.instance_id, h.aid
                FROM runs r JOIN hits h ON r.run_id=h.run_id
                WHERE COALESCE(r.scheduled_at, r.started_at) >= :since
                  AND COALESCE(r.scheduled_at, r.started_at) < :now
                  AND (:id IS NULL OR r.instance_id=:id)
            """, {"id": instance_id, "since": since, "now": now}):
                unique.add(row["aid"])
                instances[row["instance_id"]]["unique_aids"] += 1
            if instance_id in instances and _has_batches(db):
                unique.update(row[0] for row in db.execute("""
                    SELECT h.aid FROM fetcher_hits h JOIN runs r USING (run_id)
                    WHERE h.instance_id=? AND r.instance_id<>h.instance_id
                      AND COALESCE(r.scheduled_at, r.started_at) >= ?
                      AND COALESCE(r.scheduled_at, r.started_at) < ?
                """, (instance_id, since, now)))
                instances[instance_id]["unique_aids"] = len(unique)
            totals["unique_aids"] = len(unique)
        return dict(since=since, now=now, totals=totals, instances=instances)

    def show(self, run_id: str) -> dict:
        with self._connect() as db:
            row = db.execute("SELECT * FROM runs WHERE run_id=?", (run_id,)).fetchone()
            deliveries = [dict(d, response=json.loads(d["response"]) if d["response"] else None)
                          for d in db.execute("""
                              SELECT chunk, request_key, items, status, attempts, next_attempt_at,
                                     last_attempt_at, last_error, request_id, response
                              FROM deliveries WHERE run_id=? ORDER BY chunk
                          """, (run_id,))]
        if row is None:
            raise ValueError("unknown run ID")
        if row["directory"] is None:
            return dict(row)
        path = self.root / row["directory"] / "manifest.json"
        manifest = _instance_fields(json.loads(path.read_text(encoding="utf-8")))
        # Old groups name only the runner at the top level.
        manifest.setdefault("instance_id", row["instance_id"])
        if manifest.get("delivery_enabled"):
            manifest["deliveries"] = deliveries
            counts = Counter()
            for chunk in deliveries:
                counts[chunk["status"]] += chunk["items"]
            manifest.update(submitted=counts["delivered"], delivery_pending=counts["pending"],
                            delivery_failed=counts["failed"])
        for key in ("fetchers", "attempts", "windows"):
            if key in manifest:
                manifest[key] = [_instance_fields(item) for item in manifest[key]]
        return dict(manifest, directory=row["directory"])

    def trace(self, aid) -> list:
        aid = parse_aid(aid)
        with self._connect() as db:
            db.execute("BEGIN")
            members = defaultdict(list)
            if _has_batches(db):
                for row in db.execute("""
                    SELECT run_id, instance_id, locally_queued FROM fetcher_hits
                    WHERE aid=? ORDER BY instance_id
                """, (aid,)):
                    members[row["run_id"]].append(row)
            results = []
            for row in db.execute("""
                SELECT h.aid, r.instance_id, r.run_id, r.started_at, r.scheduled_at,
                       h.locally_queued, r.directory
                FROM hits h JOIN runs r ON r.run_id=h.run_id
                WHERE h.aid=? ORDER BY r.started_at, r.run_id
            """, (aid,)):
                if row["run_id"] in members:
                    results.extend(dict(row, runner_id=row["instance_id"], instance_id=member["instance_id"],
                                        locally_queued=bool(member["locally_queued"]))
                                   for member in members[row["run_id"]])
                else:
                    results.append(dict(row, locally_queued=bool(row["locally_queued"])))
            return results
