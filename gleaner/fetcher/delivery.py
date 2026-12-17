"""Freeze Checker requests at publication and send them from the scheduler."""

import json
import logging
import os
import sqlite3
import threading
import time
from contextlib import contextmanager
from http.client import HTTPConnection, HTTPException, HTTPSConnection
from urllib.parse import urlsplit

from ..util import canonical_json

LOG = logging.getLogger(__name__)
MAX_ITEMS = 1000
MAX_BODY = 4 * 1024 * 1024
TIMEOUT = 10


def checker_url():
    value = os.environ.get("GLEANER_CHECKER_URL")
    if not value:
        return None
    parsed = urlsplit(value)
    if (parsed.scheme not in ("http", "https") or not parsed.hostname or parsed.username is not None
            or parsed.path not in ("", "/") or parsed.query or parsed.fragment or parsed.port == 0
            or any(c.isspace() for c in value)):
        raise ValueError("GLEANER_CHECKER_URL must be an HTTP(S) origin without credentials")
    return value.rstrip("/")


def chunks(manifest, rows):
    """Split one instance's outbox in file order, measuring the actual UTF-8 body."""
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
    return receipt


def deliver_one(history, url):
    """A single scheduler owns delivery. No SQLite transaction spans HTTP."""
    row = history.next_delivery(int(time.time()))
    if row is None:
        return False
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
    now = int(time.time())
    retry_at = None
    if error:
        if retry:
            retry_at = now + min(3600, 10 * 2 ** min(row["attempts"], 9))
        LOG.warning("Checker delivery %s: %s (%s)", row["request_key"], error,
                    "retry scheduled" if retry else "manual review required")
    history.record_delivery(row["request_key"], now, receipt, error, retry_at)
    return True


def _send_pending(history, url, stop):
    while not stop.is_set():
        try:
            if deliver_one(history, url):
                continue
        except sqlite3.Error:
            # A lost receipt is safe to replay with the original body and key.
            LOG.exception("Unable to update the Checker delivery queue")
        stop.wait(1)


@contextmanager
def delivery_worker(history, url):
    if not url:
        yield
        return
    stop = threading.Event()
    worker = threading.Thread(target=_send_pending, args=(history, url, stop),
                              name="checker-delivery", daemon=True)
    worker.start()
    try:
        yield
    finally:
        stop.set()
        worker.join(TIMEOUT + 1)
