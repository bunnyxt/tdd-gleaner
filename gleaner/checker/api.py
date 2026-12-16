"""HTTP JSON interface of the checker service.

No authentication: bind it to a private address. A gateway in front decides
who may pass ``force_include`` or ``force_exclude``.
"""

import csv
import io
import json
import logging
import re
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit

from ..util import parse_aid
from . import store

LOG = logging.getLogger("gleaner.checker.api")
MAX_BODY = 4 * 1024 * 1024


class HttpError(Exception):
    def __init__(self, status, message):
        super().__init__(message)
        self.status = status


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
        req = store.normalize_request(body, runtime.config)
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

    @route("GET", r"/v1/batches/([^/]+)/preview")
    def get_preview(h, body, query, name):
        with runtime.pool.connection() as conn:
            if query.get("format", ["json"])[0] == "csv":
                rows = store.batch_changes(conn, runtime.ctx, store.batch_id_by_name(conn, name), None)
                return 200, rows, "csv"
            return 200, store.batch_preview(conn, runtime.ctx, name, _int(query, "limit", 200, 0, 10000))

    @route("POST", r"/v1/batches/([^/]+)/rollback")
    def post_rollback(h, body, query, name):
        by = (body or {}).get("by")
        if not isinstance(by, str) or not by.strip():
            raise HttpError(400, "by: required")
        with runtime.pool.connection() as conn:
            return 200, store.rollback(conn, runtime.ctx, name, by, (body or {}).get("note"))

    @route("GET", r"/v1/stats")
    def get_stats(h, body, query):
        with runtime.pool.connection() as conn:
            return 200, {**store.stats(conn), "process": runtime.guards.snapshot()}

    @route("GET", r"/v1/health")
    def get_health(h, body, query):
        with runtime.pool.connection() as conn:
            conn.execute("SELECT 1")
        return 200, {"ok": True}

    @route("POST", r"/v1/workers/(pause|resume)")
    def post_workers(h, body, query, verb):
        if verb == "pause":
            runtime.guards.pause("operator", "paused through the API")
        else:
            runtime.guards.resume()
        return 200, runtime.guards.snapshot()

    @route("POST", r"/v1/emitter/(pause|resume)")
    def post_emitter(h, body, query, verb):
        runtime.guards.emit = verb == "resume"
        return 200, runtime.guards.snapshot()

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
                            length = int(self.headers.get("Content-Length") or 0)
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


def make_server(runtime, host, port) -> ThreadingHTTPServer:
    server = ThreadingHTTPServer((host, port), make_handler(runtime))
    server.daemon_threads = True
    return server
