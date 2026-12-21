"""Plan and inspect independent fetcher runs in PostgreSQL."""

from collections import Counter, defaultdict
from pathlib import Path
from typing import Optional
from uuid import UUID

from ...util import parse_aid
from ..database import bind_instances, connect


# Keep each schedule write well under the 60-second statement timeout.
# A long outage can miss millions of slots once the roster is large.
SLOT_BATCH = 5000

# The CLI uses integer Unix seconds and UUID hex strings, including after restart.
_RUN_FIELDS = """
    h.instance_id, replace(h.run_id::text, '-', '') AS run_id,
    extract(epoch FROM h.scheduled_at)::bigint AS scheduled_at,
    extract(epoch FROM h.started_at)::bigint AS started_at,
    extract(epoch FROM h.finished_at)::bigint AS finished_at,
    h.status, h.skip_reason, h.requests, h.failed_attempts, h.candidates, h.locally_queued, h.error
"""
_PERIOD = """
    coalesce(h.scheduled_at, h.started_at) >= to_timestamp(%(since)s) AND
    coalesce(h.scheduled_at, h.started_at) < to_timestamp(%(now)s) AND
    (%(name)s::text IS NULL OR h.instance_id = %(name)s)
"""


def _summary(rows: list) -> dict:
    counts = dict.fromkeys(("missing", "pending", "running", "complete", "partial",
                            "failed", "skipped", "timed_out"), 0)
    manual = sum(row["scheduled_at"] is None for row in rows)
    counts.update(planned=len(rows) - manual, manual=manual, unique_aids=0)
    for row in rows:
        counts[row["status"]] += 1
    for field in ("requests", "failed_attempts", "candidates", "locally_queued",
                  "submitted", "delivery_pending", "delivery_failed"):
        counts[field] = sum(row[field] or 0 for row in rows)
    return counts


def _instance_summary(rows: list, next_slot: Optional[int]) -> dict:
    # Manual and delayed starts cannot hide a gap in scheduled observations.
    valid = sorted(row["scheduled_at"] for row in rows
                   if row["scheduled_at"] is not None and row["status"] in ("complete", "partial"))
    gaps = (later - earlier for earlier, later in zip(valid, valid[1:]))
    return dict(_summary(rows), next_scheduled_at=next_slot,
                last_valid_at=valid[-1] if valid else None, max_valid_gap_seconds=max(gaps, default=None))


def _write_slot_rows(db, rows):
    if not rows:
        return
    db.execute("""
        WITH plan AS (
            SELECT name, to_timestamp(due) AS at_time, state, reason
            FROM unnest(%s::text[], %s::bigint[], %s::text[], %s::text[]) AS t(name, due, state, reason)
        ), written AS (
            INSERT INTO schedule_history(instance_id, scheduled_at, status, skip_reason)
            SELECT name, at_time, state, reason FROM plan
            ON CONFLICT (instance_id, scheduled_at) DO UPDATE
                SET status=excluded.status, skip_reason=excluded.skip_reason
                WHERE schedule_history.status = 'pending'
        )
        UPDATE instance i SET last_planned_at = greatest(i.last_planned_at, p.latest)
        FROM (SELECT name, max(at_time) AS latest FROM plan GROUP BY name) p
        WHERE i.instance_id = p.name AND i.schedule IS NOT NULL
    """, tuple(map(list, zip(*rows))))


def _write_slots(db, slots, skipped=(), missed=()):
    """Record a batch, including the restart boundary, without overwriting final outcomes."""
    rows = [(name, due, "pending", None) for name, due in slots]
    rows.extend((name, due, "skipped", reason) for name, due, reason in skipped)
    for start in range(0, len(rows), SLOT_BATCH):
        _write_slot_rows(db, rows[start:start + SLOT_BATCH])
    batch = []
    for name, due in missed:
        batch.append((name, due, "missing", None))
        if len(batch) == SLOT_BATCH:
            _write_slot_rows(db, batch)
            batch = []
    _write_slot_rows(db, batch)


def _clear_pending(db, now):
    """Keep elapsed gaps. Future reservations can be replaced on restart."""
    db.execute("""UPDATE schedule_history SET status='missing'
                  WHERE status='pending' AND scheduled_at <= to_timestamp(%s)""", (now,))
    db.execute("DELETE FROM schedule_history WHERE status='pending'")


class History:
    """Share schedule and delivery history across instances, independent of their deduplication."""

    def __init__(self, root: Path):
        self.root = root.resolve()
        self.root.mkdir(mode=0o700, parents=True, exist_ok=True)

    def plan(self, slots, *, skipped=(), missed=()) -> None:
        with connect() as db:
            _write_slots(db, slots, skipped, missed)

    def end_session(self, now):
        with connect() as db:
            _clear_pending(db, now)
            # Reconstruct the first cancelled future slot too if we restart after it.
            db.execute("""UPDATE instance SET last_planned_at=to_timestamp(%s)
                          WHERE last_planned_at > to_timestamp(%s)""", (now, now))

    def previous_schedules(self):
        with connect() as db:
            return db.execute("""
                SELECT instance_id, schedule AS expression, timezone,
                       extract(epoch FROM ends_at)::bigint AS ends_at,
                       extract(epoch FROM last_planned_at)::bigint AS last_slot
                FROM instance WHERE schedule IS NOT NULL
            """).fetchall()

    def replace_upcoming(self, now, instances, zone, end, slots, missed) -> None:
        """Reconcile gaps under the old settings, then publish the new schedule atomically."""
        with connect() as db:
            bind_instances(db, instances.values())
            _clear_pending(db, now - 1)
            db.execute("""
                UPDATE instance SET schedule=NULL, timezone=NULL, ends_at=NULL, last_planned_at=NULL
                WHERE schedule IS NOT NULL AND NOT (instance_id = ANY(%s::text[]))
            """, (list(instances),))
            db.execute("""
                UPDATE instance i SET schedule=s.expression, timezone=%s, ends_at=to_timestamp(%s),
                                      last_planned_at=NULL
                FROM unnest(%s::text[], %s::text[]) AS s(name, expression)
                WHERE i.instance_id=s.name
            """, (zone, end, list(instances), [item.schedule for item in instances.values()]))
            _write_slots(db, slots, missed=missed)

    def unfinished(self):
        with connect() as db:
            return db.execute(f"SELECT {_RUN_FIELDS} FROM schedule_history h WHERE status='running'").fetchall()

    def start(self, instance_id: str, run_id: str, started: int, scheduled: Optional[int]) -> bool:
        """Claim a planned slot once. Manual runs always get their own row."""
        with connect() as db:
            if scheduled is None:
                db.execute("""
                    INSERT INTO schedule_history(instance_id, run_id, started_at, status)
                    VALUES (%s, %s, to_timestamp(%s), 'running')
                """, (instance_id, run_id, started))
                return True
            return db.execute("""
                UPDATE schedule_history SET status='running', started_at=to_timestamp(%s), run_id=%s
                WHERE instance_id=%s AND scheduled_at=to_timestamp(%s) AND status='pending'
                RETURNING run_id
            """, (started, run_id, instance_id, scheduled)).fetchone() is not None

    def interrupted(self, run_id, now, requests, failed_attempts):
        with connect() as db:
            db.execute("""
                UPDATE schedule_history SET status='failed', finished_at=to_timestamp(%s), error='interrupted',
                    requests=%s, failed_attempts=%s WHERE run_id=%s AND status='running'
            """, (now, requests, failed_attempts, run_id))

    def record_outcome(self, run_id: str, now: int, status: str, error: str) -> None:
        """A late exit or timeout must never replace a committed result."""
        if status not in ("timed_out", "failed"):
            raise ValueError("expected a timeout or failure")
        with connect() as db:
            db.execute("""
                UPDATE schedule_history SET status=%s, finished_at=to_timestamp(%s), error=%s
                WHERE run_id=%s AND status='running'
            """, (status, now, error, run_id))

    @staticmethod
    def _history(db, params):
        return db.execute(f"""
            SELECT {_RUN_FIELDS},
                   CASE WHEN h.scheduled_at IS NULL THEN 'manual' ELSE 'scheduled' END AS trigger,
                   counts.*
            FROM schedule_history h
            CROSS JOIN LATERAL (
                SELECT coalesce(sum(items) FILTER (WHERE status='delivered'), 0) AS submitted,
                       coalesce(sum(items) FILTER (WHERE status='pending'), 0) AS delivery_pending,
                       coalesce(sum(items) FILTER (WHERE status='failed'), 0) AS delivery_failed
                FROM delivery WHERE run_id=h.run_id
            ) counts
            WHERE {_PERIOD}
            ORDER BY coalesce(h.scheduled_at, h.started_at) DESC, h.instance_id, h.id
        """, params).fetchall()

    def history(self, instance_id: Optional[str], since: int, now: int) -> list:
        with connect() as db:
            return self._history(db, dict(name=instance_id, since=since, now=now))

    def status(self, instance_id: Optional[str], since: int, now: int) -> dict:
        params = dict(name=instance_id, since=since, now=now)
        with connect() as db:
            db.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            rows = self._history(db, params)
            upcoming = db.execute("""
                SELECT instance_id, extract(epoch FROM min(scheduled_at))::bigint AS due
                FROM schedule_history WHERE status='pending' AND scheduled_at >= to_timestamp(%(now)s)
                    AND (%(name)s::text IS NULL OR instance_id=%(name)s)
                GROUP BY instance_id
            """, params).fetchall()
            unique = db.execute(f"""
                SELECT h.instance_id, count(DISTINCT c.aid) AS aids
                FROM schedule_history h JOIN candidate c USING (run_id)
                WHERE {_PERIOD}
                GROUP BY GROUPING SETS ((h.instance_id), ())
            """, params).fetchall()
        by_instance = defaultdict(list)
        for row in rows:
            by_instance[row["instance_id"]].append(row)
        next_slot = {row["instance_id"]: row["due"] for row in upcoming}
        totals = _summary(rows)
        instances = {name: _instance_summary(by_instance[name], next_slot.get(name))
                     for name in sorted(by_instance.keys() | next_slot.keys())}
        for row in unique:
            counts = totals if row["instance_id"] is None else instances[row["instance_id"]]
            counts["unique_aids"] = row["aids"]
        return dict(since=since, now=now, totals=totals, instances=instances)

    def show(self, run_id: str) -> dict:
        key = UUID(run_id)
        with connect() as db:
            db.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            row = db.execute(f"""
                SELECT {_RUN_FIELDS}, i.template, h.config_sha256, h.params, h.windows, h.attempts, h.delivery_enabled
                FROM schedule_history h JOIN instance i USING (instance_id)
                WHERE h.run_id=%s
            """, (key,)).fetchone()
            if row is None:
                raise ValueError("unknown run ID")
            row.update(row.pop("params") or {})
            row["submitted"] = 0
            if row["delivery_enabled"]:
                deliveries = db.execute("""
                    SELECT chunk, request_key, items, status, attempts,
                           floor(extract(epoch FROM next_attempt_at))::bigint AS next_attempt_at,
                           floor(extract(epoch FROM last_attempt_at))::bigint AS last_attempt_at, last_error,
                           checker_request_id AS request_id, receipt AS response,
                           floor(extract(epoch FROM accepted_at))::bigint AS accepted_at
                    FROM delivery WHERE run_id=%s ORDER BY chunk
                """, (key,)).fetchall()
                counts = Counter()
                for chunk in deliveries:
                    counts[chunk["status"]] += chunk["items"]
                row.update(deliveries=deliveries, submitted=counts["delivered"],
                           delivery_pending=counts["pending"], delivery_failed=counts["failed"])
            return row

    def trace(self, aid) -> list:
        with connect() as db:
            return db.execute("""
                SELECT c.aid, h.instance_id, replace(h.run_id::text, '-', '') AS run_id,
                       extract(epoch FROM h.started_at)::bigint AS started_at,
                       extract(epoch FROM h.scheduled_at)::bigint AS scheduled_at,
                       floor(extract(epoch FROM c.discovered_at))::bigint AS discovered_at,
                       floor(extract(epoch FROM c.published_at))::bigint AS published_at,
                       c.origins, c.locally_queued, c.chunk, d.status AS delivery_status,
                       d.checker_request_id AS request_id
                FROM candidate c JOIN schedule_history h USING (run_id)
                LEFT JOIN delivery d USING (run_id, chunk)
                WHERE c.aid=%s ORDER BY h.started_at, h.id
            """, (parse_aid(aid),)).fetchall()
