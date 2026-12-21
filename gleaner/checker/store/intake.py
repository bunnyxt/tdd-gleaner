"""Accept requests: validation, idempotency and turning items into jobs."""

from typing import Any, Dict, List, Optional, Tuple

from psycopg.types.json import Jsonb

from ...util import canonical_json, parse_aid, sha256_bytes
from ..decide import FAILURE_REASONS
from .context import MAX_ITEMS, MODES, OVERRIDES, TAG_PATTERN, Conflict, Context, RequestError


def normalize_request(body: Any) -> Dict[str, Any]:
    """Validate a submission and return its canonical form."""
    if not isinstance(body, dict):
        raise RequestError("expected a JSON object")
    unknown = set(body) - {"request_key", "source", "mode", "override", "tag", "metadata", "items"}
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
        raise RequestError("override: expected null, force_include or force_exclude")
    if mode != "new" and override is not None:
        raise RequestError("override: only allowed with mode new")
    tag = body.get("tag")
    if tag is not None and not (isinstance(tag, str) and TAG_PATTERN.fullmatch(tag)):
        raise RequestError("tag: 1 to 100 characters of a-z, 0-9, '.', '_', ':' or '-', starting with a letter or digit")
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
    return {"request_key": key, "source": source, "mode": mode, "override": override,
            "tag": tag, "metadata": metadata,
            "items": [{"aid": aid, "metadata": meta} for aid, meta in merged.items()],
            "content_sha256": sha256_bytes(canonical_json(body).encode("utf-8"))}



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
        policy_id = ctx.policy_ids[ctx.policy(mode).name]

        request_id = conn.execute(
            "INSERT INTO request (request_key, content_sha256, source, mode, override, tag, metadata,"
            " item_count, result) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, '{}') RETURNING id",
            (req["request_key"], req["content_sha256"], req["source"], mode, override, req["tag"],
             Jsonb(req["metadata"]), len(req["items"]))).fetchone()[0]

        items = sorted(req["items"], key=lambda i: i["aid"])
        aids = [i["aid"] for i in items]
        conn.execute("INSERT INTO video_state (aid) SELECT unnest(%s::bigint[]) ON CONFLICT DO NOTHING", (aids,))
        # Lock first, then read the decision reason. A join in the locking query can
        # keep the reason from the row version seen before the wait, while
        # last_decision_id comes from the version committed during that wait.
        locked = conn.execute(
            "SELECT aid, override, last_action, last_decision_id, stock_judged_at, last_change_decision_id"
            " FROM video_state WHERE aid = ANY(%s) ORDER BY aid FOR UPDATE", (aids,)).fetchall()
        decision_ids = [row[3] for row in locked if row[3] is not None]
        reasons = dict(conn.execute("SELECT id, reason FROM decision WHERE id = ANY(%s)",
                                    (decision_ids,)).fetchall()) if decision_ids else {}
        states = {aid: (override, last_action, last_decision, stock_judged, reasons.get(last_decision), last_change)
                  for aid, override, last_action, last_decision, stock_judged, last_change in locked}
        open_jobs: Dict[int, Dict[str, int]] = {}
        for aid, kind, job_id in conn.execute(
                "SELECT aid, kind, id FROM job WHERE aid = ANY(%s) AND status <> 'done' ORDER BY aid, id FOR UPDATE",
                (aids,)):
            open_jobs.setdefault(aid, {})[kind] = job_id

        plan: List[Tuple[int, dict, str, Optional[int], Optional[int]]] = []  # aid, meta, disposition, job, decision
        new_jobs: List[int] = []
        for item in items:
            aid, meta = item["aid"], item["metadata"]
            st_override, last_action, last_decision, stock_judged, last_reason, last_change = states[aid]
            jobs = open_jobs.get(aid, {})
            if override is not None:
                conn.execute("INSERT INTO override_event (aid, value, request_id) VALUES (%s, %s, %s)",
                             (aid, override, request_id))
                conn.execute("UPDATE video_state SET override = %s, updated_at = now() WHERE aid = %s", (override, aid))
                # An open override job takes the latest value; an open new job becomes the
                # override job (the override decides anyway) and stops waiting out a rate
                # limit or retry delay. A stock job is left alone: it sees the override when
                # it finishes and records no change.
                job = jobs.get("override") or jobs.get("new")
                if job:
                    conn.execute("UPDATE job SET kind = 'override', override = %s, policy_id = %s,"
                                 " not_before = least(not_before, now()), updated_at = now() WHERE id = %s",
                                 (override, policy_id, job))
                    plan.append((aid, meta, "coalesced", job, None))
                else:
                    new_jobs.append(aid)
                    plan.append((aid, meta, "queued", None, None))
            elif mode == "new" and (jobs.get("new") or jobs.get("override")):
                plan.append((aid, meta, "coalesced", jobs.get("new") or jobs.get("override"), None))
            elif mode == "stock" and jobs.get("stock"):
                plan.append((aid, meta, "coalesced", jobs["stock"], None))
            elif mode == "new" and last_reason == "override_blocks" and last_change is not None:
                # override_blocks is not a content verdict. Reuse the include or untrack
                # that the override already recorded, which may be older than this decision.
                plan.append((aid, meta, "reused", None, last_change))
            elif mode == "new" and last_decision is not None and last_reason not in FAILURE_REASONS:
                # Reuse content verdicts only; a failed fetch or judgment is tried again.
                plan.append((aid, meta, "reused", None, last_decision))
            elif mode == "stock" and stock_judged is not None:
                plan.append((aid, meta, "skipped", None, last_decision))
            else:
                new_jobs.append(aid)
                plan.append((aid, meta, "queued", None, None))

        created: Dict[int, int] = {}
        if new_jobs:
            kind = "override" if override else mode
            for job_id, aid in conn.execute(
                    "INSERT INTO job (aid, kind, override, policy_id)"
                    " SELECT a, %s, %s, %s FROM unnest(%s::bigint[]) AS a ORDER BY a RETURNING id, aid",
                    (kind, override, policy_id,
                     new_jobs)).fetchall():
                created[aid] = job_id
        counts = {"queued": 0, "coalesced": 0, "reused": 0, "skipped": 0}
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
