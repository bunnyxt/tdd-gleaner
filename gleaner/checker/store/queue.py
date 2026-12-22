"""Job queue: claim with a lease, release, and record the outcome."""

import uuid
from dataclasses import dataclass
from typing import List, Optional

from psycopg.types.json import Jsonb

from ..decide import FAILURE_REASONS, State, decide
from ..pipeline import RATE_LIMIT_DELAYS, Judgment, Snapshot, rate_limit_delay
from .context import Context


@dataclass
class Claim:
    job_id: int
    aid: int
    token: str
    tries: int
    policy_id: int


# Claim order: a manual override must not wait behind a bulk stock review, and
# new candidates should not either. Matches the job_ready index in schema.sql.
JOB_PRIORITY = "CASE kind WHEN 'override' THEN 0 WHEN 'new' THEN 1 ELSE 2 END"


def claim(conn, lease_seconds: int) -> Optional[Claim]:
    token = str(uuid.uuid4())
    with conn.transaction():
        row = conn.execute(
            "UPDATE job SET status = 'running', claim_token = %s, lease_until = now() + make_interval(secs => %s),"
            " tries = tries + 1, updated_at = now()"
            " WHERE id = (SELECT id FROM job WHERE (status = 'pending' AND not_before <= now())"
            "             OR (status = 'running' AND lease_until < now())"
            "             ORDER BY " + JOB_PRIORITY + ", id LIMIT 1 FOR UPDATE SKIP LOCKED)"
            " RETURNING id, aid, tries, policy_id", (token, lease_seconds)).fetchone()
    return Claim(row[0], row[1], token, row[2], row[3]) if row else None


def renew(conn, c: Claim, lease_seconds: int) -> bool:
    """Extend a live claim. Returns False when this worker no longer holds the job."""
    with conn.transaction():
        row = conn.execute(
            "UPDATE job SET lease_until = now() + make_interval(secs => %s), updated_at = now()"
            " WHERE id = %s AND claim_token = %s AND status = 'running' RETURNING id",
            (lease_seconds, c.job_id, c.token)).fetchone()
    return row is not None


def release(conn, c: Claim, delay_seconds: float, count_try: bool = False) -> None:
    """Put a claimed job back, for example while the model proxy is down."""
    with conn.transaction():
        conn.execute("UPDATE job SET status = 'pending', claim_token = NULL, lease_until = NULL,"
                     " not_before = now() + make_interval(secs => %s), tries = tries - %s, updated_at = now()"
                     " WHERE id = %s AND claim_token = %s", (delay_seconds, 0 if count_try else 1, c.job_id, c.token))


def release_unfinished(conn, claims: List[Claim], timeout_ms: int) -> int:
    """Put claimed jobs back at once, without using a try, in one statement.

    Bounded by ``timeout_ms`` (lock waits included) so a stopping process never
    hangs here; a job not released keeps its lease and comes back when it
    expires. A claim already lost to another worker is left alone.
    """
    if not claims:
        return 0
    with conn.transaction():
        conn.execute("SELECT set_config('statement_timeout', %s, true), set_config('lock_timeout', %s, true)",
                     (str(timeout_ms), str(timeout_ms)))
        return conn.execute(
            "UPDATE job SET status = 'pending', claim_token = NULL, lease_until = NULL, not_before = now(),"
            " tries = tries - 1, updated_at = now()"
            " WHERE (id, claim_token) IN (SELECT * FROM unnest(%s::bigint[], %s::uuid[]))",
            ([c.job_id for c in claims], [c.token for c in claims])).rowcount


def _insert_snapshot(conn, s: Snapshot) -> int:
    return conn.execute(
        "INSERT INTO snapshot (aid, status, input_text, input_sha256, view_outcome, tags_outcome, view_code,"
        " tags_code, attempts, worker_ids, error) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s) RETURNING id",
        (s.aid, s.status, s.input_text, s.input_sha256, s.view_outcome, s.tags_outcome, s.view_code, s.tags_code,
         s.attempts, s.worker_ids, s.error)).fetchone()[0]


def _insert_judgment(conn, snapshot_id: int, checker_id: int, j: Judgment) -> int:
    p = j.probabilities
    return conn.execute(
        "INSERT INTO judgment (snapshot_id, checker_id, status, p_uses_voicebank, p_is_vocal_work, returned_model,"
        " usage, input_tokens, cost_usd, latency_ms, attempts, raw_response, error)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s) RETURNING id",
        (snapshot_id, checker_id, j.status, p.get("uses_voicebank"), p.get("is_vocal_work"), j.returned_model,
         Jsonb(j.usage) if j.usage is not None else None, j.input_tokens, j.cost_usd, j.latency_ms, j.attempts,
         Jsonb(j.raw_response) if j.raw_response is not None else None, j.error)).fetchone()[0]


def _record_decision(conn, aid, job_id, action, reason, judgment_id, policy_id, prev) -> int:
    decision_id = conn.execute(
        "INSERT INTO decision (aid, job_id, action, reason, judgment_id, policy_id, prev_decision_id)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s) RETURNING id",
        (aid, job_id, action, reason, judgment_id, policy_id, prev)).fetchone()[0]
    if action != "none":
        conn.execute("INSERT INTO emission_queue (decision_id) VALUES (%s)", (decision_id,))
        conn.execute("UPDATE video_state SET last_action = %s, last_change_decision_id = %s WHERE aid = %s",
                     (action, decision_id, aid))
    conn.execute("UPDATE video_state SET last_decision_id = %s, updated_at = now() WHERE aid = %s", (decision_id, aid))
    return decision_id


def complete(conn, ctx: Context, c: Claim, snapshot: Snapshot, judgment: Optional[Judgment]) -> str:
    """Archive the fetch and judgment, then decide. Returns done, retry or lost."""
    with conn.transaction():
        conn.execute("INSERT INTO video_state (aid) VALUES (%s) ON CONFLICT DO NOTHING", (c.aid,))
        st = conn.execute("SELECT override, last_action, last_decision_id FROM video_state WHERE aid = %s FOR UPDATE",
                          (c.aid,)).fetchone()
        job = conn.execute("SELECT kind, override, policy_id, status, claim_token, tries FROM job"
                           " WHERE id = %s FOR UPDATE", (c.job_id,)).fetchone()
        snapshot_id = _insert_snapshot(conn, snapshot)
        # A concurrent override may have changed the job since this attempt started.
        _, checker_id = ctx.checker_for(c.policy_id)
        judgment_id = _insert_judgment(conn, snapshot_id, checker_id, judgment) if judgment else None
        kind, override, policy_id, status, token, tries = job
        if status != "running" or str(token) != c.token:
            return "lost"  # the lease expired and another worker took the job; keep the archive only
        if snapshot.rate_limited and kind != "override":  # an override decides at once, as for any failed fetch
            count = conn.execute("UPDATE job SET rate_limits = rate_limits + 1 WHERE id = %s RETURNING rate_limits",
                                 (c.job_id,)).fetchone()[0]
            if count <= len(RATE_LIMIT_DELAYS):
                # Not the video's fault: wait without using a try, while workers move on.
                conn.execute("UPDATE job SET status = 'pending', claim_token = NULL, lease_until = NULL,"
                             " snapshot_id = %s, judgment_id = %s, tries = tries - 1,"
                             " not_before = now() + make_interval(secs => %s), updated_at = now() WHERE id = %s",
                             (snapshot_id, judgment_id, rate_limit_delay(count, snapshot.retry_after), c.job_id))
                return "rate_limited"
        delay = None
        if kind != "override":
            if snapshot.status == "failed" and snapshot.transient:
                delay = ctx.config.retry_delay(tries, fetch=True)
            elif judgment is not None and judgment.status in ("rate_limited", "timeout", "transport_error", "server_error"):
                delay = ctx.config.retry_delay(tries, fetch=False)
        if delay is not None:
            conn.execute("UPDATE job SET status = 'pending', claim_token = NULL, lease_until = NULL, snapshot_id = %s,"
                         " judgment_id = %s, not_before = now() + make_interval(secs => %s), updated_at = now()"
                         " WHERE id = %s", (snapshot_id, judgment_id, delay, c.job_id))
            return "retry"
        policy = ctx.policy_by_id(conn, policy_id)
        outcome = decide(kind, override, State(st[0], st[1]), snapshot.status,
                         judgment.status if judgment else None, judgment.probabilities if judgment else None, policy)
        decision_id = _record_decision(conn, c.aid, c.job_id, outcome.action, outcome.reason, judgment_id,
                                       policy_id, st[2])
        if kind == "stock" and outcome.reason not in FAILURE_REASONS:
            conn.execute("UPDATE video_state SET stock_judged_at = now() WHERE aid = %s", (c.aid,))
        conn.execute("UPDATE job SET status = 'done', claim_token = NULL, lease_until = NULL, snapshot_id = %s,"
                     " judgment_id = %s, decision_id = %s, updated_at = now() WHERE id = %s",
                     (snapshot_id, judgment_id, decision_id, c.job_id))
        return "done"
