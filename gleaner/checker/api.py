"""HTTP JSON interface of the checker service.

No authentication: bind it to a private address. A gateway in front decides
who may pass ``force_include`` or ``force_exclude``.
"""

import csv
import io
import json
import logging
import re
import threading
from concurrent.futures import Future
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit

from psycopg import OperationalError

from ..util import parse_aid
from . import store

LOG = logging.getLogger("gleaner.checker.api")
MAX_BODY = 4 * 1024 * 1024


class HttpError(Exception):
    def __init__(self, status, message):
        super().__init__(message)
        self.status = status


def _content_length(value):
    """Return a declared body length. A missing header means an empty body."""
    if value is None or value == "":
        return 0
    if not isinstance(value, str) or re.fullmatch(r"[0-9]+", value) is None:
        raise HttpError(400, "Content-Length: expected a non-negative integer")
    return int(value)


def _int(query, name, default, low, high):
    try:
        value = int(query.get(name, [default])[0])
    except ValueError:
        raise HttpError(400, f"{name}: expected an integer") from None
    return max(low, min(high, value))


def make_handler(runtime):
    routes = []

    def route(method, pattern):
        def register(fn):
            routes.append((method, re.compile(pattern + r"\Z"), fn))
            return fn
        return register

    @route("POST", r"/v1/requests")
    def post_request(h, body, query):
        req = store.normalize_request(body)
        with runtime.pool.connection() as conn:
            return store.submit(conn, runtime.ctx, req)

    @route("GET", r"/v1/requests/(\d+)")
    def get_request(h, body, query, request_id):
        with runtime.pool.connection() as conn:
            view = store.request_view(conn, int(request_id), _int(query, "limit", 100, 1, 1000),
                                      _int(query, "offset", 0, 0, 10 ** 9))
        if view is None:
            raise HttpError(404, "no such request")
        return 200, view

    @route("GET", r"/v1/videos/(\d+)")
    def get_video(h, body, query, aid):
        with runtime.pool.connection() as conn:
            return 200, store.video_view(conn, parse_aid(aid))

    def probe(read, *, full=False):
        try:
            with runtime.pool.connection(timeout=1) as conn, conn.transaction():
                if full:
                    conn.execute("SET LOCAL statement_timeout = '15s'")
                else:
                    conn.execute("SET LOCAL statement_timeout = '1s'")
                return read(conn)
        except OperationalError as exc:
            LOG.warning("database probe unavailable (%s)", type(exc).__name__)
            raise HttpError(503, "database probe unavailable") from exc

    # Concurrent diagnostic requests share one historical scan. Do not cache
    # the result across calls or make readiness wait for this scan.
    stats_lock = threading.Lock()
    current_scan = None

    @route("GET", r"/v1/stats")
    def get_stats(h, body, query):
        nonlocal current_scan
        with stats_lock:
            leader = current_scan is None
            if leader:
                current_scan = Future()
            scan = current_scan
        if leader:
            try:
                scan.set_result(probe(store.stats, full=True))
            except Exception as exc:
                scan.set_exception(exc)
            finally:
                with stats_lock:
                    current_scan = None
        return 200, {**scan.result(), "process": runtime.guards.snapshot()}

    @route("GET", r"/v1/status")
    def get_status(h, body, query):
        data = probe(store.status)
        return 200, {**data, "process": runtime.guards.snapshot(), "pool": runtime.pool.get_stats()}

    @route("GET", r"/v1/health")
    def get_health(h, body, query):
        probe(lambda conn: conn.execute("SELECT 1"))
        return 200, {"ok": True}

    class Handler(BaseHTTPRequestHandler):
        server_version = "tdd-gleaner-checker"

        def log_message(self, fmt, *args):
            LOG.info("%s %s", self.address_string(), fmt % args)

        def _dispatch(self, method):
            parts = urlsplit(self.path)
            try:
                for m, pattern, fn in routes:
                    match = pattern.match(parts.path)
                    if match and m == method:
                        body = None
                        if method == "POST":
                            length = _content_length(self.headers.get("Content-Length"))
                            if length > MAX_BODY:
                                raise HttpError(413, "body too large")
                            raw = self.rfile.read(length) if length else b""
                            try:
                                body = json.loads(raw) if raw else None
                            except ValueError:
                                raise HttpError(400, "body is not JSON") from None
                        result = fn(self, body, parse_qs(parts.query), *match.groups())
                        return self._send(*result)
                raise HttpError(404, "not found")
            except HttpError as exc:
                self._send(exc.status, {"error": str(exc)})
            except store.RequestError as exc:
                self._send(400, {"error": str(exc)})
            except store.Conflict as exc:
                self._send(409, {"error": str(exc)})
            except (LookupError, ValueError) as exc:
                self._send(404 if isinstance(exc, LookupError) else 400, {"error": str(exc)})
            except Exception:
                LOG.exception("request failed")
                self._send(500, {"error": "internal error"})

        def _send(self, status, payload, kind="json"):
            if kind == "csv":
                out = io.StringIO()
                writer = csv.DictWriter(out, fieldnames=list(payload[0]) if payload else ["aid"])
                writer.writeheader()
                writer.writerows(payload)
                data, ctype = out.getvalue().encode("utf-8"), "text/csv; charset=utf-8"
            else:
                data = json.dumps(payload, ensure_ascii=False, default=str).encode("utf-8")
                ctype = "application/json; charset=utf-8"
            self.send_response(status)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self):
            self._dispatch("GET")

        def do_POST(self):
            self._dispatch("POST")

    return Handler


class CheckerServer(ThreadingHTTPServer):
    # A burst of submissions must leave room for simultaneous status probes.
    request_queue_size = 32


def make_server(runtime, host, port) -> ThreadingHTTPServer:
    return CheckerServer((host, port), make_handler(runtime))
