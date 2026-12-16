"""Database operations for the checker service.

Every function takes a psycopg connection whose ``search_path`` starts with
the checker schema. Table names outside that schema (the message table, the
video table) come from the validated configuration and are qualified.

Lock order, to avoid deadlocks: ``video_state`` rows (ascending aid), then
``job`` rows.
"""

import uuid
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple

from psycopg.types.json import Jsonb

from ..util import canonical_json, parse_aid, sha256_bytes
from .config import Config, Policy
from .decide import State, decide, reverse
from .pipeline import Judgment, Snapshot

MAX_ITEMS = 1000
MODES = ("new", "stock", "recheck")
OVERRIDES = (None, "force_include", "force_exclude", "auto")


class RequestError(ValueError):
    """A client error: the HTTP layer answers 400."""


class Conflict(ValueError):
    """A request key was reused with different content: HTTP 409."""


@dataclass
class Context:
    """Reference rows created once at start-up."""

    config: Config
    checker_id: int
    policy_ids: Dict[str, int]  # policy name -> id

    def policy(self, key: str) -> Policy:
        return self.config.policies[key]

    def policy_by_id(self, policy_id: int) -> Policy:
        for p in self.config.policies.values():
            if self.policy_ids[p.name] == policy_id:
                return p
        raise KeyError(policy_id)


# -- reference rows ---------------------------------------------------------


def ensure_reference(conn, config: Config) -> Context:
    spec = config.checker
    with conn.transaction():
        conn.execute(
            "INSERT INTO checker (name, provider, model, input_schema, questions, questions_sha256)"
            " VALUES (%s, %s, %s, %s, %s, %s) ON CONFLICT DO NOTHING",
            (spec.name, spec.provider, spec.model, spec.input_schema, Jsonb(spec.questions), spec.questions_sha256))
        checker_id = conn.execute(
            "SELECT id FROM checker WHERE name = %s AND provider = %s AND model = %s AND input_schema = %s"
            " AND questions_sha256 = %s",
            (spec.name, spec.provider, spec.model, spec.input_schema, spec.questions_sha256)).fetchone()[0]
        policy_ids = {}
        for p in config.policies.values():
            conn.execute("INSERT INTO policy (name, rule, rule_sha256) VALUES (%s, %s, %s) ON CONFLICT DO NOTHING",
                         (p.name, Jsonb(p.rule), p.rule_sha256))
            policy_ids[p.name] = conn.execute("SELECT id FROM policy WHERE name = %s AND rule_sha256 = %s",
                                              (p.name, p.rule_sha256)).fetchone()[0]
    return Context(config, checker_id, policy_ids)


# -- intake -----------------------------------------------------------------


def normalize_request(body: Any, config: Config) -> Dict[str, Any]:
    """Validate a submission and return its canonical form."""
    if not isinstance(body, dict):
        raise RequestError("expected a JSON object")
    unknown = set(body) - {"request_key", "source", "mode", "override", "batch", "policy", "note", "metadata", "items"}
    if unknown:
        raise RequestError(f"unknown fields: {', '.join(sorted(unknown))}")
    key, source = body.get("request_key"), body.get("source")
    for name, value in (("request_key", key), ("source", source)):
        if not isinstance(value, str) or not value.strip() or len(value) > 200:
            raise RequestError(f"{name}: expected a non-empty string of at most 200 characters")
    mode = body.get("mode", "new")
    if mode not in MODES:
        raise RequestError(f"mode: expected one of {', '.join(MODES)}")
    override = body.get("override")
    if override not in OVERRIDES:
        raise RequestError("override: expected null, force_include, force_exclude or auto")
    batch = body.get("batch")
    if mode in ("stock", "recheck"):
        if not isinstance(batch, str) or not batch.strip() or len(batch) > 100:
            raise RequestError(f"batch: required for mode {mode}")
        if override is not None:
            raise RequestError("override: only allowed with mode new")
    elif batch is not None:
        raise RequestError("batch: only used with mode stock or recheck")
    policy = body.get("policy")
    if policy is not None and (mode != "recheck" or policy not in config.policies):
        raise RequestError("policy: only for mode recheck, and must name a configured policy")
    note = body.get("note")
    if note is not None and not isinstance(note, str):
        raise RequestError("note: expected a string")
    metadata = body.get("metadata", {})
    if not isinstance(metadata, dict):
        raise RequestError("metadata: expected an object")
    items = body.get("items")
    if not isinstance(items, list) or not 1 <= len(items) <= MAX_ITEMS:
        raise RequestError(f"items: expected 1 to {MAX_ITEMS} entries")
    merged: Dict[int, dict] = {}
    for index, item in enumerate(items):
        if not isinstance(item, dict) or set(item) - {"aid", "metadata"}:
            raise RequestError(f"items[{index}]: expected aid and optional metadata")
        try:
            aid = parse_aid(item.get("aid"))
        except ValueError as exc:
            raise RequestError(f"items[{index}]: {exc}") from None
        meta = item.get("metadata", {})
        if not isinstance(meta, dict):
            raise RequestError(f"items[{index}].metadata: expected an object")
        merged.setdefault(aid, meta)  # first occurrence wins; the request keeps the original body
    return {"request_key": key, "source": source, "mode": mode, "override": override, "batch": batch,
            "policy": policy, "note": note, "metadata": metadata,
            "items": [{"aid": aid, "metadata": meta} for aid, meta in merged.items()],
            "content_sha256": sha256_bytes(canonical_json(body).encode("utf-8"))}


def _batch(conn, ctx: Context, name: str, kind: str, policy: Policy, actor: str) -> int:
    policy_id = ctx.policy_ids[policy.name]
    row = conn.execute("SELECT id, kind, policy_id FROM batch WHERE name = %s", (name,)).fetchone()
    if row:
        if row[1] != kind or row[2] != policy_id:
            raise RequestError(f"batch {name!r} already exists with a different kind or policy")
        return row[0]
    batch_id = conn.execute("INSERT INTO batch (name, kind, policy_id, created_by) VALUES (%s, %s, %s, %s) RETURNING id",
                            (name, kind, policy_id, actor)).fetchone()[0]
    conn.execute("INSERT INTO batch_event (batch_id, event, actor) VALUES (%s, 'created', %s)", (batch_id, actor))
    return batch_id


def submit(conn, ctx: Context, req: Dict[str, Any]) -> Tuple[int, Dict[str, Any]]:
    """Record a submission and queue work. Returns (HTTP status, result)."""
    with conn.transaction():
        # Serialize submissions that share a key; the unique index alone would raise.
        conn.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (req["request_key"],))
        row = conn.execute("SELECT content_sha256, result FROM request WHERE request_key = %s",
                           (req["request_key"],)).fetchone()
        if row:
            if row[0] != req["content_sha256"]:
                raise Conflict("request_key was already used with different content")
            return 200, row[1]

        mode, override = req["mode"], req["override"]
        batch_id = None
        if mode == "stock":
            policy = ctx.policy("stock")
            batch_id = _batch(conn, ctx, req["batch"], "stock", policy, req["source"])
        elif mode == "recheck":
            policy = ctx.config.policies[req["policy"]] if req["policy"] else ctx.policy("stock")
            batch_id = _batch(conn, ctx, req["batch"], "recheck", policy, req["source"])
        else:
            policy = ctx.policy("new")
        policy_id = ctx.policy_ids[policy.name]

        request_id = conn.execute(
            "INSERT INTO request (request_key, content_sha256, source, mode, override, batch_id, note, metadata,"
            " item_count, result) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, '{}') RETURNING id",
            (req["request_key"], req["content_sha256"], req["source"], mode, override, batch_id, req["note"],
             Jsonb(req["metadata"]), len(req["items"]))).fetchone()[0]

        items = sorted(req["items"], key=lambda i: i["aid"])
        aids = [i["aid"] for i in items]
        conn.execute("INSERT INTO video_state (aid) SELECT unnest(%s::bigint[]) ON CONFLICT DO NOTHING", (aids,))
        states = {r[0]: r[1:] for r in conn.execute(
            "SELECT aid, override, last_action, last_decision_id, stock_judged_at FROM video_state"
            " WHERE aid = ANY(%s) ORDER BY aid FOR UPDATE", (aids,))}
        open_jobs = {r[0]: r[1] for r in conn.execute(
            "SELECT aid, id FROM job WHERE aid = ANY(%s) AND status <> 'done' ORDER BY aid FOR UPDATE", (aids,))}
        collected = set()
        if mode == "new" and override is None and ctx.config.video_table:
            collected = {r[0] for r in conn.execute(
                f"SELECT aid FROM {ctx.config.video_table} WHERE aid = ANY(%s)", (aids,))}

        plan: List[Tuple[int, dict, str, Optional[int], Optional[int]]] = []  # aid, meta, disposition, job, decision
        new_jobs: List[int] = []
        for item in items:
            aid, meta = item["aid"], item["metadata"]
            st_override, last_action, last_decision, stock_judged = states[aid]
            job = open_jobs.get(aid)
            if override is not None:
                conn.execute("INSERT INTO override_event (aid, value, request_id, note) VALUES (%s, %s, %s, %s)",
                             (aid, override, request_id, req["note"]))
                conn.execute("UPDATE video_state SET override = %s, updated_at = now() WHERE aid = %s", (override, aid))
                if override == "auto":
                    plan.append((aid, meta, "override_cleared", None, None))
                elif job:
                    conn.execute("UPDATE job SET kind = 'override', override = %s, batch_id = NULL, policy_id = %s,"
                                 " updated_at = now() WHERE id = %s", (override, policy_id, job))
                    plan.append((aid, meta, "coalesced", job, None))
                else:
                    new_jobs.append(aid)
                    plan.append((aid, meta, "queued", None, None))
            elif job:
                plan.append((aid, meta, "coalesced", job, None))
            elif mode == "new" and last_decision is not None:
                plan.append((aid, meta, "reused", None, last_decision))
            elif mode == "new" and aid in collected:
                plan.append((aid, meta, "already_collected", None, None))
            elif mode == "stock" and stock_judged is not None:
                plan.append((aid, meta, "skipped", None, last_decision))
            else:
                new_jobs.append(aid)
                plan.append((aid, meta, "queued", None, None))

        created: Dict[int, int] = {}
        if new_jobs:
            kind = "override" if override else mode
            for job_id, aid in conn.execute(
                    "INSERT INTO job (aid, kind, override, batch_id, policy_id)"
                    " SELECT a, %s, %s, %s, %s FROM unnest(%s::bigint[]) AS a ORDER BY a RETURNING id, aid",
                    (kind, override if override in ("force_include", "force_exclude") else None, batch_id, policy_id,
                     new_jobs)).fetchall():
                created[aid] = job_id
        counts = {"queued": 0, "coalesced": 0, "reused": 0, "already_collected": 0, "skipped": 0, "override_cleared": 0}
        rows = []
        for aid, meta, disposition, job, decision in plan:
            counts[disposition] += 1
            rows.append((request_id, aid, Jsonb(meta), disposition, created.get(aid, job), decision))
        with conn.cursor() as cur:
            cur.executemany("INSERT INTO request_item (request_id, aid, metadata, disposition, job_id, decision_id)"
                            " VALUES (%s, %s, %s, %s, %s, %s)", rows)
        result = {"request_id": request_id, "items": len(items), **counts}
        conn.execute("UPDATE request SET result = %s WHERE id = %s", (Jsonb(result), request_id))
        return 202, result


# -- worker -----------------------------------------------------------------


@dataclass
class Claim:
    job_id: int
    aid: int
    token: str
    tries: int


def claim(conn, lease_seconds: int) -> Optional[Claim]:
    token = str(uuid.uuid4())
    with conn.transaction():
        row = conn.execute(
            "UPDATE job SET status = 'running', claim_token = %s, lease_until = now() + make_interval(secs => %s),"
            " tries = tries + 1, updated_at = now()"
            " WHERE id = (SELECT id FROM job WHERE (status = 'pending' AND not_before <= now())"
            "             OR (status = 'running' AND lease_until < now())"
            "             ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED)"
            " RETURNING id, aid, tries", (token, lease_seconds)).fetchone()
    return Claim(row[0], row[1], token, row[2]) if row else None


def release(conn, c: Claim, delay_seconds: float, count_try: bool = False) -> None:
    """Put a claimed job back, for example while the platform is rate limiting."""
    with conn.transaction():
        conn.execute("UPDATE job SET status = 'pending', claim_token = NULL, lease_until = NULL,"
                     " not_before = now() + make_interval(secs => %s), tries = tries - %s, updated_at = now()"
                     " WHERE id = %s AND claim_token = %s", (delay_seconds, 0 if count_try else 1, c.job_id, c.token))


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


def _record_decision(conn, aid, job_id, batch_id, action, reason, judgment_id, policy_id, prev) -> int:
    decision_id = conn.execute(
        "INSERT INTO decision (aid, job_id, batch_id, action, reason, judgment_id, policy_id, prev_decision_id)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s, %s) RETURNING id",
        (aid, job_id, batch_id, action, reason, judgment_id, policy_id, prev)).fetchone()[0]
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
        job = conn.execute("SELECT kind, override, batch_id, policy_id, status, claim_token, tries FROM job"
                           " WHERE id = %s FOR UPDATE", (c.job_id,)).fetchone()
        snapshot_id = _insert_snapshot(conn, snapshot)
        judgment_id = _insert_judgment(conn, snapshot_id, ctx.checker_id, judgment) if judgment else None
        kind, override, batch_id, policy_id, status, token, tries = job
        if status != "running" or str(token) != c.token:
            return "lost"  # the lease expired and another worker took the job; keep the archive only
        transient = (snapshot.status == "failed" and snapshot.transient) or (
            judgment is not None and judgment.status in ("rate_limited", "timeout", "transport_error", "server_error"))
        if transient and tries < ctx.config.max_tries and kind != "override":
            conn.execute("UPDATE job SET status = 'pending', claim_token = NULL, lease_until = NULL, snapshot_id = %s,"
                         " judgment_id = %s, not_before = now() + make_interval(secs => %s), updated_at = now()"
                         " WHERE id = %s", (snapshot_id, judgment_id, ctx.config.retry_delay_seconds * tries, c.job_id))
            return "retry"
        policy = ctx.policy_by_id(policy_id)
        outcome = decide(kind, override, State(st[0], st[1]), snapshot.status,
                         judgment.status if judgment else None, judgment.probabilities if judgment else None, policy)
        decision_id = _record_decision(conn, c.aid, c.job_id, batch_id, outcome.action, outcome.reason, judgment_id,
                                       policy_id, st[2])
        if kind == "stock" and outcome.reason in ("policy_stop", "policy_keep"):
            conn.execute("UPDATE video_state SET stock_judged_at = now() WHERE aid = %s", (c.aid,))
        conn.execute("UPDATE job SET status = 'done', claim_token = NULL, lease_until = NULL, snapshot_id = %s,"
                     " judgment_id = %s, decision_id = %s, updated_at = now() WHERE id = %s",
                     (snapshot_id, judgment_id, decision_id, c.job_id))
        return "done"


# -- emitter ----------------------------------------------------------------


EMITTER_LOCK = 0x676C65616E6572  # "gleaner"


def emit_some(conn, ctx: Context, limit: int = 1000) -> int:
    """Write queued decisions to the message table, in decision order."""
    with conn.transaction():
        rows = conn.execute(
            "SELECT d.id, d.aid, d.action FROM emission_queue q JOIN decision d ON d.id = q.decision_id"
            " ORDER BY q.decision_id LIMIT %s FOR UPDATE OF q SKIP LOCKED", (limit,)).fetchall()
        if not rows:
            return 0
        ids = [r[0] for r in rows]
        sent = conn.execute(
            f"INSERT INTO {ctx.config.message_table} (aid, action, decision_id)"
            " SELECT a, b, c FROM unnest(%s::bigint[], %s::text[], %s::bigint[]) WITH ORDINALITY AS t(a, b, c, n)"
            " ORDER BY n RETURNING id, decision_id", ([r[1] for r in rows], [r[2] for r in rows], ids)).fetchall()
        with conn.cursor() as cur:
            cur.executemany("INSERT INTO emission (decision_id, message_id) VALUES (%s, %s)",
                            [(d, m) for m, d in sent])
        conn.execute("DELETE FROM emission_queue WHERE decision_id = ANY(%s)", (ids,))
        return len(rows)


# -- batches ----------------------------------------------------------------


def rollback(conn, ctx: Context, name: str, actor: str, note: Optional[str], chunk: int = 1000) -> Dict[str, Any]:
    """Reverse every change of a batch that no later decision has replaced.

    Idempotent: running it again continues where it stopped.
    """
    with conn.transaction():
        target = conn.execute("SELECT id, kind FROM batch WHERE name = %s", (name,)).fetchone()
        if not target:
            raise LookupError(f"no batch {name!r}")
        rb_name = f"{name}:rollback"
        row = conn.execute("SELECT id FROM batch WHERE name = %s", (rb_name,)).fetchone()
        if row:
            rb_id = row[0]
        else:
            rb_id = conn.execute("INSERT INTO batch (name, kind, rollback_of, created_by, note)"
                                 " VALUES (%s, 'rollback', %s, %s, %s) RETURNING id",
                                 (rb_name, target[0], actor, note)).fetchone()[0]
            conn.execute("INSERT INTO batch_event (batch_id, event, actor, detail) VALUES (%s, 'rollback', %s, %s)",
                         (target[0], actor, Jsonb({"rollback_batch": rb_name, "note": note})))
    reversed_count = skipped = 0
    cursor = 0
    while True:
        with conn.transaction():
            rows = conn.execute(
                "SELECT d.id, d.aid, d.action FROM decision d WHERE d.batch_id = %s AND d.action <> 'none'"
                " AND d.id > %s ORDER BY d.id LIMIT %s", (target[0], cursor, chunk)).fetchall()
            if not rows:
                break
            cursor = rows[-1][0]
            for decision_id, aid, action in sorted(rows, key=lambda r: r[1]):
                st = conn.execute("SELECT last_change_decision_id, last_decision_id FROM video_state"
                                  " WHERE aid = %s FOR UPDATE", (aid,)).fetchone()
                done = conn.execute("SELECT 1 FROM decision WHERE batch_id = %s AND aid = %s",
                                    (rb_id, aid)).fetchone()
                if done:
                    continue
                if st is None or st[0] != decision_id:
                    skipped += 1
                    continue
                _record_decision(conn, aid, None, rb_id, reverse(action), "rollback", None, None, st[1])
                reversed_count += 1
    return {"batch": rb_name, "reversed": reversed_count, "skipped_changed_later": skipped}


def batch_preview(conn, ctx: Context, name: str, limit: int = 200) -> Dict[str, Any]:
    target = conn.execute("SELECT id, kind, created_at FROM batch WHERE name = %s", (name,)).fetchone()
    if not target:
        raise LookupError(f"no batch {name!r}")
    batch_id = target[0]
    jobs = dict(conn.execute("SELECT status, count(*) FROM job WHERE batch_id = %s GROUP BY status", (batch_id,)).fetchall())
    reasons = [{"action": a, "reason": r, "count": n} for a, r, n in conn.execute(
        "SELECT action, reason, count(*) FROM decision WHERE batch_id = %s GROUP BY action, reason ORDER BY 3 DESC",
        (batch_id,))]
    emitted = conn.execute("SELECT count(*) FROM decision d JOIN emission e ON e.decision_id = d.id"
                           " WHERE d.batch_id = %s", (batch_id,)).fetchone()[0]
    result = {"batch": name, "kind": target[1], "created_at": target[2].isoformat(), "jobs": jobs,
              "decisions": reasons, "emitted": emitted}
    if ctx.config.video_table and ctx.config.latest_table:
        result["strata"] = [{"views": b, "tid_30": t, "action": a, "count": n} for b, t, a, n in conn.execute(
            "SELECT CASE WHEN l.view IS NULL THEN 'unknown' WHEN l.view < 1000 THEN '<1k' WHEN l.view < 10000 THEN '1k-10k'"
            " WHEN l.view < 100000 THEN '10k-100k' ELSE '>=100k' END, v.tid = 30, d.action, count(*)"
            f" FROM decision d LEFT JOIN {ctx.config.video_table} v ON v.aid = d.aid"
            f" LEFT JOIN {ctx.config.latest_table} l ON l.aid = d.aid"
            " WHERE d.batch_id = %s GROUP BY 1, 2, 3 ORDER BY 1, 2, 3", (batch_id,))]
    result["changes"] = batch_changes(conn, ctx, batch_id, limit)
    return result


def batch_changes(conn, ctx: Context, batch_id: int, limit: Optional[int]) -> List[Dict[str, Any]]:
    """Changed videos, most viewed first when view counts are available."""
    view = "l.view" if ctx.config.latest_table else "NULL::integer"
    join = f"LEFT JOIN {ctx.config.latest_table} l ON l.aid = d.aid" if ctx.config.latest_table else ""
    rows = conn.execute(
        f"SELECT d.aid, d.action, d.reason, j.p_uses_voicebank, j.p_is_vocal_work, {view},"
        " (s.input_text::jsonb ->> 'title') FROM decision d"
        " LEFT JOIN judgment j ON j.id = d.judgment_id LEFT JOIN snapshot s ON s.id = j.snapshot_id"
        f" {join} WHERE d.batch_id = %s AND d.action <> 'none'"
        f" ORDER BY {view} DESC NULLS LAST, d.id" + (" LIMIT %s" if limit else ""),
        (batch_id, limit) if limit else (batch_id,)).fetchall()
    keys = ("aid", "action", "reason", "p_uses_voicebank", "p_is_vocal_work", "view", "title")
    return [dict(zip(keys, r)) for r in rows]


def batch_id_by_name(conn, name: str) -> int:
    row = conn.execute("SELECT id FROM batch WHERE name = %s", (name,)).fetchone()
    if not row:
        raise LookupError(f"no batch {name!r}")
    return row[0]


# -- read views -------------------------------------------------------------


def _rows(conn, query, params):
    cur = conn.execute(query, params)
    names = [c.name for c in cur.description]
    return [{k: (v.isoformat() if hasattr(v, "isoformat") else v) for k, v in zip(names, row)} for row in cur]


def request_view(conn, request_id: int, limit: int = 100, offset: int = 0) -> Optional[Dict[str, Any]]:
    head = _rows(conn, "SELECT id, request_key, source, mode, override, batch_id, note, metadata, item_count, result,"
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
        "decisions": _rows(conn, "SELECT d.id, d.action, d.reason, d.job_id, b.name AS batch, p.name AS policy,"
                                 " d.judgment_id, d.created_at, e.message_id, e.emitted_at FROM decision d"
                                 " LEFT JOIN batch b ON b.id = d.batch_id LEFT JOIN policy p ON p.id = d.policy_id"
                                 " LEFT JOIN emission e ON e.decision_id = d.id WHERE d.aid = %s ORDER BY d.id", (aid,)),
    }


def stats(conn) -> Dict[str, Any]:
    jobs = dict(conn.execute("SELECT status, count(*) FROM job GROUP BY status").fetchall())
    ready = conn.execute("SELECT count(*) FROM job WHERE status = 'pending' AND not_before <= now()").fetchone()[0]
    queue = conn.execute("SELECT count(*) FROM emission_queue").fetchone()[0]
    cost = conn.execute("SELECT count(*), coalesce(sum(cost_usd), 0) FROM judgment").fetchone()
    return {"jobs": jobs, "jobs_ready": ready, "emission_queue": queue,
            "judgments": cost[0], "judgment_cost_usd": float(cost[1])}
