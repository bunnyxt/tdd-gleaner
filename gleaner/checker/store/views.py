"""Read-only views: request progress, a video's archive, statistics."""

from typing import Any, Dict, Optional

from ..decide import FAILURE_REASONS
from ..pipeline import RATE_LIMIT_DELAYS


def _rows(conn, query, params):
    cur = conn.execute(query, params)
    names = [c.name for c in cur.description]
    return [{k: (v.isoformat() if hasattr(v, "isoformat") else v) for k, v in zip(names, row)} for row in cur]


def request_view(conn, request_id: int, limit: int = 100, offset: int = 0) -> Optional[Dict[str, Any]]:
    head = _rows(conn, "SELECT id, request_key, source, mode, override, tag, metadata, item_count, result,"
                       " received_at FROM request WHERE id = %s", (request_id,))
    if not head:
        return None
    progress = dict(conn.execute(
        "SELECT coalesce(j.status, 'none'), count(*) FROM request_item i LEFT JOIN job j ON j.id = i.job_id"
        " WHERE i.request_id = %s GROUP BY 1", (request_id,)).fetchall())
    items = _rows(conn,
                  "SELECT i.aid, i.disposition, i.metadata, i.job_id, j.status AS job_status,"
                  " coalesce(i.decision_id, j.decision_id) AS decision_id, d.action, d.reason"
                  " FROM request_item i LEFT JOIN job j ON j.id = i.job_id"
                  " LEFT JOIN decision d ON d.id = coalesce(i.decision_id, j.decision_id)"
                  " WHERE i.request_id = %s ORDER BY i.aid LIMIT %s OFFSET %s", (request_id, limit, offset))
    return {**head[0], "jobs": progress, "items": items}


def video_view(conn, aid: int) -> Dict[str, Any]:
    state = _rows(conn, "SELECT * FROM video_state WHERE aid = %s", (aid,))
    return {
        "aid": aid,
        "state": state[0] if state else None,
        "requests": _rows(conn, "SELECT r.id, r.request_key, r.source, r.mode, r.override, r.received_at,"
                                " i.disposition, i.metadata FROM request_item i JOIN request r ON r.id = i.request_id"
                                " WHERE i.aid = %s ORDER BY r.id", (aid,)),
        "overrides": _rows(conn, "SELECT * FROM override_event WHERE aid = %s ORDER BY id", (aid,)),
        "snapshots": _rows(conn, "SELECT id, status, input_text, view_outcome, tags_outcome, attempts, worker_ids,"
                                 " error, fetched_at FROM snapshot WHERE aid = %s ORDER BY id", (aid,)),
        "judgments": _rows(conn, "SELECT j.id, j.snapshot_id, c.name AS checker, j.status, j.p_uses_voicebank,"
                                 " j.p_is_vocal_work, j.returned_model, j.cost_usd, j.error, j.created_at"
                                 " FROM judgment j JOIN snapshot s ON s.id = j.snapshot_id"
                                 " JOIN checker c ON c.id = j.checker_id WHERE s.aid = %s ORDER BY j.id", (aid,)),
        "decisions": _rows(conn, "SELECT d.id, d.action, d.reason, d.job_id, p.name AS policy,"
                                 " d.judgment_id, d.created_at, e.emitted_at FROM decision d"
                                 " LEFT JOIN policy p ON p.id = d.policy_id"
                                 " LEFT JOIN emission e ON e.decision_id = d.id WHERE d.aid = %s ORDER BY d.id", (aid,)),
    }


def status(conn) -> Dict[str, Any]:
    """Read open work and cluster headroom without scanning completed jobs.

    Count other roles even when PostgreSQL hides their backend type. Hidden
    database workers may make this estimate conservative. The probe itself
    is already using a slot.
    """
    pending, running, ready, waiting, queue, capacity, used = conn.execute("""
        SELECT count(*) FILTER (WHERE status = 'pending'),
               count(*) FILTER (WHERE status = 'running'),
               count(*) FILTER (WHERE status = 'pending' AND not_before <= now()),
               count(*) FILTER (WHERE status = 'pending' AND rate_limits > 0),
               (SELECT count(*) FROM emission_queue),
               current_setting('max_connections')::int
                 - current_setting('superuser_reserved_connections')::int
                 - coalesce(current_setting('reserved_connections', true)::int, 0),
               (SELECT count(*) FROM pg_stat_activity
                WHERE backend_type = 'client backend' OR (backend_type IS NULL AND datid IS NOT NULL))
        FROM job WHERE status <> 'done'
    """).fetchone()
    return {"jobs": {"pending": pending, "running": running}, "jobs_ready": ready,
            "rate_limited_jobs": {"waiting": waiting}, "emission_queue": queue,
            "database": {"ordinary_capacity": capacity, "clients": used,
                         "ordinary_free": max(0, capacity - used)}}


def stats(conn) -> Dict[str, Any]:
    jobs = dict(conn.execute("SELECT status, count(*) FROM job GROUP BY status").fetchall())
    ready = conn.execute("SELECT count(*) FROM job WHERE status = 'pending' AND not_before <= now()").fetchone()[0]
    queue = conn.execute("SELECT count(*) FROM emission_queue").fetchone()[0]
    cost = conn.execute("SELECT count(*), coalesce(sum(cost_usd), 0) FROM judgment").fetchone()
    limited = conn.execute(
        "SELECT count(*) FILTER (WHERE j.status = 'pending'),"
        " count(*) FILTER (WHERE j.status = 'done' AND d.reason <> ALL(%s)),"
        " count(*) FILTER (WHERE j.status = 'done' AND j.rate_limits > %s)"
        " FROM job j LEFT JOIN decision d ON d.id = j.decision_id WHERE j.rate_limits > 0",
        (list(FAILURE_REASONS), len(RATE_LIMIT_DELAYS))).fetchone()
    return {"jobs": jobs, "jobs_ready": ready, "emission_queue": queue,
            "judgments": cost[0], "judgment_cost_usd": float(cost[1]),
            "rate_limited_jobs": {"waiting": limited[0], "succeeded_after_wait": limited[1], "exhausted": limited[2]}}
