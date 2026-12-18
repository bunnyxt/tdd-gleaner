"""Publish one run's observations, template state and frozen requests atomically."""

import time

from .. import delivery
from ..database import connect


def publish(run, template, candidates):
    from psycopg.types.json import Jsonb

    name, key = run["instance_id"], run["run_id"]
    with connect() as db:
        # Serialize against timeout/recovery. A stale child cannot claim any aids.
        if db.execute("""SELECT 1 FROM schedule_history
                         WHERE instance_id=%s AND run_id=%s AND status='running' FOR UPDATE""",
                      (name, key)).fetchone() is None:
            raise ValueError("run is no longer active")
        observed = run["status"] in ("complete", "partial")
        if observed and not run["delivery_enabled"]:
            # A manual run can overlap the first scheduler opting into delivery.
            if db.execute("SELECT origin_sha256 FROM delivery_target FOR SHARE").fetchone()["origin_sha256"]:
                raise ValueError("Checker delivery was enabled during discovery. Retry with the original URL.")
        new = template.export(db, name, key, candidates) if observed else {}
        chunks = {}
        if run["delivery_enabled"] and new:
            submission = template.submission(run, new)
            if [item["aid"] for item in submission.items] != [int(aid) for aid in new]:
                raise ValueError("submission must preserve exported aids in discovery order")
            chunks = delivery.enqueue(db, name, key, submission)
        with db.cursor() as cursor:
            cursor.executemany("""
                INSERT INTO candidate(run_id, aid, discovered_at, published_at, origins, locally_queued, chunk)
                VALUES (%s, %s, %s, to_timestamp(%s), %s, %s, %s)
            """, ((key, int(aid), min(o["discovered_at"] for o in origins), origins[0].get("published_at"),
                   Jsonb(origins), aid in new, chunks.get(int(aid))) for aid, origins in candidates.items()))
        run.update(finished_at=int(time.time()), candidates=len(candidates) if observed else None,
                   locally_queued=len(new), submitted=0)
        params = {k: run[k] for k in ("params", "interval_seconds", "timezone", "window") if k in run}
        db.execute("""
            UPDATE schedule_history SET finished_at=to_timestamp(%s), status=%s, skip_reason=%s,
                config_sha256=%s, params=%s, windows=%s, attempts=%s, requests=%s, failed_attempts=%s,
                candidates=%s, locally_queued=%s, delivery_enabled=%s, error=%s
            WHERE run_id=%s
        """, (run["finished_at"], run["status"], run.get("skip_reason"), run["config_sha256"],
              Jsonb(params), Jsonb(run["windows"]), Jsonb(run["attempts"]), run["requests"],
              run["failed_attempts"], run["candidates"], len(new), run["delivery_enabled"], run["error"], key))
