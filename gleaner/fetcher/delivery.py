"""Freeze Checker requests at publication and send them from the scheduler."""

import json
import logging
import os
import threading
from contextlib import contextmanager
from http.client import HTTPConnection, HTTPException, HTTPSConnection
from urllib.parse import urlsplit

from ..util import canonical_json, sha256_bytes
from .database import connect

LOG = logging.getLogger(__name__)
MAX_ITEMS = 1000
MAX_BODY = 4 * 1024 * 1024
TIMEOUT = 10


def checker_url():
    value = os.environ.get("GLEANER_CHECKER_URL")
    if not value:
        return None
    try:
        parsed = urlsplit(value)
        if (parsed.scheme not in ("http", "https") or not parsed.hostname or parsed.username is not None
                or parsed.path not in ("", "/") or parsed.query or parsed.fragment or parsed.port == 0
                or any(c.isspace() or ord(c) < 32 for c in value)):
            raise ValueError
    except ValueError:
        raise ValueError("GLEANER_CHECKER_URL must be an HTTP(S) origin without credentials") from None
    return value.rstrip("/")


def chunks(manifest, rows):
    """Split exports in discovery order, measuring the actual UTF-8 body."""
    source, run_id = manifest["instance_id"], manifest["run_id"]
    template = manifest["template"]
    ranking = template == "evocalrank"

    def header(number):
        key = f"{source}:{run_id}:{number}"
        fields = dict(request_key=key, source=source, mode="new",
                      override="force_include" if ranking else None,
                      metadata=dict(run_id=run_id, template=template))
        return key, canonical_json(fields)[:-1].encode() + b',"items":['

    number = 0
    key, prefix = header(number)
    items = []
    size = len(prefix) + 2  # closing ]}
    for row in rows:
        meta = row["metadata"]
        if meta["template"] != template or row.get("force_include", False) is not ranking:
            raise ValueError("outbox template or override mismatch")
        item = canonical_json(dict(aid=row["aid"], metadata=meta)).encode()
        if items and (len(items) >= MAX_ITEMS or size + 1 + len(item) > MAX_BODY):
            yield number, key, len(items), prefix + b",".join(items) + b"]}"
            number += 1
            key, prefix = header(number)
            items = []
            size = len(prefix) + 2
        size += len(item) + bool(items)
        items.append(item)
    if items:
        yield number, key, len(items), prefix + b",".join(items) + b"]}"


def enqueue(db, manifest, rows):
    """Freeze requests in the caller's transaction and link each aid to its chunk."""
    assignments = {}
    offset = 0
    for number, key, count, body in chunks(manifest, rows):
        oversized = len(body) > MAX_BODY
        db.execute("""
            INSERT INTO delivery (run_id, chunk, request_key, items, body, status, next_attempt_at, last_error)
            VALUES (%s, %s, %s, %s, %s, %s, CASE WHEN %s THEN NULL ELSE now() END, %s)
        """, (manifest["run_id"], number, key, count, body, "failed" if oversized else "pending",
              oversized, "item exceeds Checker limit" if oversized else None))
        for row in rows[offset:offset + count]:
            assignments[row["aid"]] = number
        offset += count
    return assignments


def has_pending():
    """Include retrying chunks while they wait for their next attempt."""
    with connect() as db:
        return db.execute("SELECT 1 FROM delivery WHERE status='pending' LIMIT 1").fetchone() is not None


def _post(url, body):
    # Connect directly. Never follow redirects or forward a private batch to a proxy.
    parsed = urlsplit(url)
    client = HTTPSConnection if parsed.scheme == "https" else HTTPConnection
    connection = client(parsed.hostname, parsed.port, timeout=TIMEOUT)
    try:
        connection.request("POST", "/v1/requests", body, {"Content-Type": "application/json"})
        response = connection.getresponse()
        return response.status, response.read(65536)
    finally:
        connection.close()


def _receipt(raw, count):
    receipt = json.loads(raw)
    fields = ("queued", "coalesced", "reused", "skipped")
    if (not isinstance(receipt, dict)
            or any(type(receipt.get(k)) is not int or receipt[k] < 0
                   for k in ("request_id", "items", *fields))
            or not 0 < receipt["request_id"] < 2**63 or receipt["items"] != count
            or sum(receipt[k] for k in fields) != count):
        raise ValueError("invalid Checker receipt")
    return {k: receipt[k] for k in ("request_id", "items", *fields)}


def _record(key, receipt, error, retry_delay):
    """A lost write leaves the original body and idempotency key available for replay."""
    from psycopg.types.json import Jsonb

    status = "delivered" if receipt else ("pending" if retry_delay is not None else "failed")
    with connect() as db:
        db.execute("""
            UPDATE delivery
            SET status=%s, attempts=attempts+1, last_attempt_at=now(), last_error=%s,
                next_attempt_at=now() + make_interval(secs => %s),
                checker_request_id=%s, receipt=%s,
                accepted_at=CASE WHEN %s THEN now() END,
                body=CASE WHEN %s THEN NULL ELSE body END
            WHERE request_key=%s AND status='pending'
        """, (status, error, retry_delay, receipt["request_id"] if receipt else None,
              Jsonb(receipt) if receipt else None, bool(receipt), bool(receipt), key))


def deliver_one(url):
    """A single scheduler owns delivery. No database transaction spans HTTP."""
    with connect() as db:
        row = db.execute("""
            SELECT request_key, items, body, attempts, (SELECT origin_sha256 FROM delivery_target) AS target
            FROM delivery WHERE status='pending' AND next_attempt_at <= now()
            ORDER BY next_attempt_at, run_id, chunk LIMIT 1
        """).fetchone()
    if row is None:
        return False
    if not url or row["target"] != sha256_bytes(url.encode()):
        raise ValueError("set the original GLEANER_CHECKER_URL before delivery")
    receipt = error = None
    retry = True
    try:
        status, raw = _post(url, row["body"])
        if status in (200, 202):
            receipt = _receipt(raw, row["items"])
        else:
            error = f"HTTP {status}"
            retry = status in (408, 429) or status >= 500
    except (OSError, HTTPException, ValueError, RecursionError) as exc:
        # The server may have committed the request before the connection failed.
        error = type(exc).__name__
    retry_delay = None
    if error:
        if retry:
            retry_delay = min(3600, 10 * 2 ** min(row["attempts"], 9))
        LOG.warning("Checker delivery %s: %s (%s)", row["request_key"], error,
                    "retry scheduled" if retry else "manual review required")
    _record(row["request_key"], receipt, error, retry_delay)
    return True


def _send_pending(url, stop):
    from psycopg import Error

    while not stop.is_set():
        try:
            if deliver_one(url):
                continue
        except (Error, ValueError) as exc:
            # A database error can contain the request body or connection details.
            LOG.error("Unable to process the Checker delivery queue (%s)", type(exc).__name__)
        stop.wait(1)


@contextmanager
def delivery_worker(url):
    if not url:
        yield
        return
    stop = threading.Event()
    worker = threading.Thread(target=_send_pending, args=(url, stop), name="checker-delivery", daemon=True)
    worker.start()
    try:
        yield
    finally:
        stop.set()
        worker.join(TIMEOUT + 1)
