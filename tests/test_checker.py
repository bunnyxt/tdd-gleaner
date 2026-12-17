"""Checker service tests.

Unit tests always run. Database tests need a disposable PostgreSQL database:
set GLEANER_CHECKER_TEST_DSN (for example ``host=/tmp dbname=scratch``). Each
test creates its own schemas and drops them afterwards. No test contacts the
network.
"""

import json
import os
import tempfile
import threading
import unittest
import urllib.request
import uuid
from pathlib import Path

from gleaner.checker import decide as d
from gleaner.checker.config import ConfigError, Policy, load
from gleaner.checker.pipeline import AttemptLog, ProviderStop, fetch_snapshot, judge
from gleaner.lab.providers import HttpResult
from gleaner.service import ApiError

TEST_DSN = os.environ.get("GLEANER_CHECKER_TEST_DSN")
try:
    import psycopg  # noqa: F401  (the checker extra)
    HAVE_PSYCOPG = True
except ImportError:
    HAVE_PSYCOPG = False
NEW = Policy("include-new", "include", {"uses_voicebank": 0.25, "is_vocal_work": 0.25})
STOP = Policy("stock-stop", "stop", {"uses_voicebank": 0.10, "is_vocal_work": 0.05})
QUESTIONS = {"questions": {"uses_voicebank": "Q1?", "is_vocal_work": "Q2?"}}


def api_error(endpoint, outcome, http_status=200, api_code=None):
    return ApiError({"call_id": "x", "endpoint": endpoint, "attempt": 1, "outcome": outcome,
                     "http_status": http_status, "api_code": api_code})


class FakeService:
    """Stands in for BilibiliService. ``videos`` maps aid to title or an ApiError."""

    def __init__(self, videos, log, tags=None):
        self.videos, self.log, self.calls = videos, log, 0
        self.tags = {} if tags is None else tags  # aid -> ApiError raised by video_tags

    def _attempt(self, endpoint):
        self.calls += 1
        self.log({"worker_id": "fake", "endpoint": endpoint}, b"")

    def video_view(self, aid):
        self._attempt("video_view")
        value = self.videos[aid]
        if isinstance(value, ApiError):
            raise value
        return {"aid": aid, "title": value, "desc": "d"}

    def video_tags(self, aid):
        self._attempt("video_tags")
        if aid in self.tags:
            raise self.tags[aid]
        return [{"tag_name": "t"}]


def model_transport(probabilities):
    """Answers with probabilities chosen by the title inside the input."""

    def transport(url, headers, body, timeout):
        request = json.loads(body)
        title = json.loads(request["state"])["title"]
        voice, work = probabilities[title]
        data = {"model": "jev-test", "usage": {"input_tokens": 100},
                "answers": {"uses_voicebank": {"type": "noul", "noul": voice},
                            "is_vocal_work": {"type": "noul", "noul": work}}}
        return HttpResult(200, json.dumps(data).encode(), {})

    return transport


class DecideTest(unittest.TestCase):
    def test_new_candidates(self):
        good, bad = {"uses_voicebank": 0.9, "is_vocal_work": 0.3}, {"uses_voicebank": 0.9, "is_vocal_work": 0.2}
        self.assertEqual(d.decide("new", None, d.State(), "ok", "ok", good, NEW), ("include", "policy_include"))
        self.assertEqual(d.decide("new", None, d.State(), "ok", "ok", bad, NEW), ("none", "policy_reject"))
        self.assertEqual(d.decide("new", None, d.State(None, "untrack"), "ok", "ok", good, NEW),
                         ("none", "already_untracked"))
        for value in ("force_include", "force_exclude"):  # the override job decides
            self.assertEqual(d.decide("new", None, d.State(value), "ok", "ok", good, NEW), ("none", "override_blocks"))
        self.assertEqual(d.decide("new", None, d.State(), "unavailable", None, None, NEW), ("none", "unavailable"))
        self.assertEqual(d.decide("new", None, d.State(), "failed", None, None, NEW), ("none", "fetch_failed"))
        self.assertEqual(d.decide("new", None, d.State(), "ok", "timeout", {}, NEW), ("none", "judge_failed"))

    def test_stock_rule_s1(self):
        self.assertEqual(d.decide("stock", None, d.State(), "ok", "ok",
                                  {"uses_voicebank": 0.09, "is_vocal_work": 0.9}, STOP), ("untrack", "policy_stop"))
        self.assertEqual(d.decide("stock", None, d.State(), "ok", "ok",
                                  {"uses_voicebank": 0.5, "is_vocal_work": 0.049}, STOP), ("untrack", "policy_stop"))
        self.assertEqual(d.decide("stock", None, d.State(), "ok", "ok",
                                  {"uses_voicebank": 0.10, "is_vocal_work": 0.05}, STOP), ("none", "policy_keep"))
        for value in ("force_include", "force_exclude"):
            self.assertEqual(d.decide("stock", None, d.State(value), "ok", "ok",
                                      {"uses_voicebank": 0.0, "is_vocal_work": 0.0}, STOP), ("none", "override_blocks"))

    def test_override_ignores_failures(self):
        self.assertEqual(d.decide("override", "force_include", d.State(None, "include"), "failed", None, None, NEW),
                         ("include", "force_include"))
        self.assertEqual(d.decide("override", "force_exclude", d.State(), "ok", "ok", {}, NEW),
                         ("untrack", "force_exclude"))



class PipelineTest(unittest.TestCase):
    def test_snapshot_states(self):
        log = AttemptLog()
        service = FakeService({1: "title", 2: api_error("video_view", "unavailable", api_code=-404),
                               3: api_error("video_view", "http_error", 412), 4: api_error("video_view", "timeout")},
                              log)
        ok = fetch_snapshot(service, log, 1)
        self.assertEqual((ok.status, ok.attempts, ok.worker_ids), ("ok", 2, ["fake"]))
        self.assertEqual(json.loads(ok.input_text), {"title": "title", "desc": "d", "tags": ["t"]})
        self.assertEqual(fetch_snapshot(service, log, 2).status, "unavailable")
        limited = fetch_snapshot(service, log, 3)
        self.assertEqual((limited.status, limited.view_outcome, limited.rate_limited, limited.transient),
                         ("failed", "rate_limited", "video_view", False))
        failed = fetch_snapshot(service, log, 4)
        self.assertEqual((failed.status, failed.transient), ("failed", True))

    def test_rate_limited_tags_and_reported_calls(self):
        log, calls = AttemptLog(), []
        error = api_error("video_tags", "http_error", 412)
        error.retry_after = 600.0
        service = FakeService({5: "title", 6: "title", 7: "title"}, log,
                              tags={5: error, 6: api_error("video_tags", "api_error", api_code=-352)})
        snaps = [fetch_snapshot(service, log, aid, on_call=lambda e, l: calls.append((e, l))) for aid in (5, 6, 7)]
        self.assertEqual([(x.status, x.tags_outcome, x.rate_limited) for x in snaps],
                         [("failed", "rate_limited", "video_tags")] * 2 + [("ok", "ok", None)])
        self.assertEqual((snaps[0].retry_after, snaps[1].retry_after), (600.0, None))
        self.assertEqual(calls, [("video_view", False), ("video_tags", True)] * 2
                         + [("video_view", False), ("video_tags", False)])

    def test_rate_limit_delays(self):
        from gleaner.checker.pipeline import RATE_LIMIT_DELAYS, rate_limit_delay
        self.assertEqual(RATE_LIMIT_DELAYS, (300, 1800, 7200, 21600, 86400))
        self.assertEqual([rate_limit_delay(n, rand=lambda: 0.5) for n in range(1, 6)], list(RATE_LIMIT_DELAYS))
        self.assertAlmostEqual(rate_limit_delay(1, rand=lambda: 0.0), 270)
        self.assertAlmostEqual(rate_limit_delay(1, rand=lambda: 1.0), 330)
        self.assertEqual(rate_limit_delay(1, retry_after=900, rand=lambda: 0.5), 900)  # the platform's wait wins

    @unittest.skipUnless(HAVE_PSYCOPG, "install the checker extra")
    def test_only_widespread_rate_limits_pause_workers(self):
        from gleaner.checker.runtime import Guards
        with tempfile.TemporaryDirectory() as tmp:
            guards = Guards(load(write_config(tmp)), emit=False)
        for i in range(100):  # exactly 80% limited: not more than 80%
            guards.fetch_call("video_tags", i < 80)
            guards.fetch_call("video_view", True)  # each endpoint has its own window
            if i == 98:
                self.assertTrue(guards.can_work())  # the window is not full yet
        stats = guards.snapshot()["rate_limits"]
        self.assertEqual(stats["video_tags"], {"limited_calls": 80, "recent_ratio": 0.8, "recent_calls": 100,
                                               "backoff_s": 0.0})
        self.assertEqual(stats["video_view"]["limited_calls"], 100)
        self.assertFalse(guards.can_work())  # paused by video_view
        self.assertEqual(guards.rate_backoff["video_view"], 30.0)
        self.assertEqual(guards.snapshot()["rate_limits"]["video_view"]["recent_calls"], 0)  # fresh window
        for _ in range(100):
            guards.fetch_call("video_view", True)
        self.assertEqual(guards.rate_backoff["video_view"], 60.0)  # still blocked: back off longer
        for _ in range(100):
            guards.fetch_call("video_view", False)
        self.assertEqual(guards.rate_backoff["video_view"], 0.0)  # healthy window resets the backoff

    @unittest.skipUnless(HAVE_PSYCOPG, "install the checker extra")
    def test_a_healthy_endpoint_does_not_reset_another_endpoints_backoff(self):
        # Every details call succeeds while every tags call is rate limited.
        from gleaner.checker.runtime import Guards
        with tempfile.TemporaryDirectory() as tmp:
            guards = Guards(load(write_config(tmp)), emit=False)
        pauses = []
        for _ in range(300):
            guards.fetch_call("video_view", False)
            before = guards.rate_backoff["video_tags"]
            guards.fetch_call("video_tags", True)
            if guards.rate_backoff["video_tags"] != before:
                pauses.append(guards.rate_backoff["video_tags"])
        self.assertEqual(pauses, [30.0, 60.0, 120.0])

    def test_judge_retries_transient_errors(self):
        calls = []

        def flaky(url, headers, body, timeout):
            calls.append(1)
            if len(calls) == 1:
                return HttpResult(503, b"busy", {})
            return model_transport({"a": (0.5, 0.6)})(url, headers, body, timeout)

        spec = _spec()
        j = judge(spec, "k", json.dumps({"title": "a", "desc": "", "tags": []}), transport=flaky, sleep=lambda s: None)
        self.assertEqual((j.status, j.attempts, j.probabilities), ("ok", 2, {"uses_voicebank": 0.5, "is_vocal_work": 0.6}))
        self.assertAlmostEqual(j.cost_usd, 100 * 0.042 / 1e6)

    def test_every_attempt_is_counted(self):
        sent, counted = [], []

        def busy(url, headers, body, timeout):
            sent.append(1)
            return HttpResult(503, b"busy", {})

        j = judge(_spec(), "k", "{}", transport=busy, sleep=lambda s: None, on_call=lambda: counted.append(1))
        self.assertEqual((j.status, len(sent), len(counted)), ("server_error", 3, 3))

    def test_removed_spending_caps_are_rejected(self):
        with tempfile.TemporaryDirectory() as d:
            path = write_config(d, guards={"max_cost_usd": None, "failure_window": 500})
            with self.assertRaisesRegex(ConfigError, "max_cost_usd no longer exist"):
                load(path)


def _spec():
    from gleaner.checker.config import CheckerSpec
    return CheckerSpec("test", "jev", "jev-1.14.0", QUESTIONS["questions"], "x", 5.0, 3)


def write_config(directory, **overrides):
    directory = Path(directory)
    (directory / "questions.json").write_text(json.dumps(QUESTIONS))
    (directory / "bilibili.json").write_text(json.dumps({"workers": [{"id": "w", "url": "https://w.invalid"}]}))
    data = {"bilibili": "bilibili.json",
            "checker": {"name": "jev-1.14.0/test", "model": "jev-1.14.0", "questions": "questions.json"},
            "policies": {"new": {"name": "include-new-0.25", "type": "include", "uses_voicebank": 0.25, "is_vocal_work": 0.25},
                         "stock": {"name": "stock-stop-s1", "type": "stop", "uses_voicebank": 0.10, "is_vocal_work": 0.05}},
            "workers": {"threads": 1, "max_tries": 2, "retry_delay_seconds": 0}}
    data.update(overrides)
    (directory / "checker.json").write_text(json.dumps(data))
    return directory / "checker.json"


class FakeSocksProxy:
    """A one-connection-at-a-time SOCKS5 proxy that maps every name to 127.0.0.1."""

    def __init__(self, refuse=False):
        import socket
        self.refuse = refuse  # answer CONNECT with "host unreachable", as when the exit is offline
        self.names = []
        self.server = socket.create_server(("127.0.0.1", 0))
        self.port = self.server.getsockname()[1]
        threading.Thread(target=self._serve, daemon=True).start()

    def _serve(self):
        import socket
        import struct
        while True:
            try:
                client, _ = self.server.accept()
            except OSError:
                return
            with client:
                client.recv(3)
                client.sendall(b"\x05\x00")
                head = client.recv(5)
                name = client.recv(head[4]).decode()
                port = struct.unpack(">H", client.recv(2))[0]
                self.names.append(name)
                if self.refuse:
                    client.sendall(b"\x05\x04\x00\x01\x00\x00\x00\x00\x00\x00")
                    continue
                upstream = socket.create_connection(("127.0.0.1", port))
                client.sendall(b"\x05\x00\x00\x01\x7f\x00\x00\x01" + struct.pack(">H", port))
                self._pipe(client, upstream)

    @staticmethod
    def _pipe(a, b):
        import select
        with b:
            while True:
                ready, _, _ = select.select([a, b], [], [], 5)
                if not ready:
                    return
                for src in ready:
                    data = src.recv(65536)
                    if not data:
                        return
                    (b if src is a else a).sendall(data)

    def close(self):
        self.server.close()


class ProxyTest(unittest.TestCase):
    def test_model_request_goes_through_the_proxy(self):
        from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
        from gleaner.checker.proxy import socks_transport
        seen = []

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                seen.append((self.headers["Host"], self.headers["Authorization"],
                             self.rfile.read(int(self.headers["Content-Length"]))))
                payload = b'{"ok": true}'
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

            def log_message(self, *args):
                pass

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        proxy = FakeSocksProxy()
        try:
            send = socks_transport(f"socks5h://127.0.0.1:{proxy.port}")
            port = server.server_address[1]
            result = send(f"http://model.invalid:{port}/v1/ask", {"Authorization": "Bearer k"}, b"{}", 5)
            self.assertEqual((result.status, result.body), (200, b'{"ok": true}'))
            self.assertEqual(proxy.names, ["model.invalid"])  # the proxy resolved the name
            self.assertEqual(seen, [(f"model.invalid:{port}", "Bearer k", b"{}")])
        finally:
            proxy.close()
            server.shutdown()
            server.server_close()

    def _keepalive_server(self, close_after_first=False):
        from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
        seen = []

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def do_POST(self):
                self.rfile.read(int(self.headers["Content-Length"]))
                seen.append(self.client_address)
                payload = b'{"ok": true}'
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)
                if close_after_first and len(seen) == 1:
                    self.close_connection = True  # drop the connection without announcing it

            def log_message(self, *args):
                pass

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        return server, seen

    def test_connection_is_kept_between_calls(self):
        from gleaner.checker.proxy import socks_transport
        server, seen = self._keepalive_server()
        proxy = FakeSocksProxy()
        self.addCleanup(proxy.close)
        send = socks_transport(f"socks5h://127.0.0.1:{proxy.port}")
        self.addCleanup(send.close)
        url = f"http://model.invalid:{server.server_address[1]}/v1/ask"
        results = [send(url, {}, b"{}", 5) for _ in range(3)]
        self.assertEqual([r.status for r in results], [200, 200, 200])
        self.assertEqual(len(proxy.names), 1)  # one tunnel for all three calls
        self.assertEqual(len(set(seen)), 1)

    def test_dropped_connection_is_reopened_once(self):
        from gleaner.checker.proxy import socks_transport
        server, seen = self._keepalive_server(close_after_first=True)
        proxy = FakeSocksProxy()
        self.addCleanup(proxy.close)
        send = socks_transport(f"socks5h://127.0.0.1:{proxy.port}")
        self.addCleanup(send.close)
        url = f"http://model.invalid:{server.server_address[1]}/v1/ask"
        self.assertEqual(send(url, {}, b"{}", 5).status, 200)
        self.assertEqual(send(url, {}, b"{}", 5).status, 200)  # the stale connection is replaced
        self.assertEqual(len(proxy.names), 2)

    def test_threads_are_spread_across_proxies(self):
        from gleaner.checker.proxy import socks_transport
        server, seen = self._keepalive_server()
        proxies = [FakeSocksProxy(), FakeSocksProxy()]
        for p in proxies:
            self.addCleanup(p.close)
        send = socks_transport([f"socks5h://127.0.0.1:{p.port}" for p in proxies])
        self.addCleanup(send.close)
        url = f"http://model.invalid:{server.server_address[1]}/v1/ask"
        statuses = []
        threads = [threading.Thread(target=lambda: statuses.append(send(url, {}, b"{}", 5).status)) for _ in range(2)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(10)
        self.assertEqual(statuses, [200, 200])
        self.assertEqual([len(p.names) for p in proxies], [1, 1])

    def test_unreachable_proxy_raises(self):
        import socket
        from gleaner.checker.proxy import ProxyUnavailable, socks_transport
        with socket.create_server(("127.0.0.1", 0)) as probe:
            port = probe.getsockname()[1]
        with self.assertRaises(ProxyUnavailable):  # nothing listens: connection refused
            socks_transport(f"socks5h://127.0.0.1:{port}")("https://model.invalid/v1", {}, b"{}", 2)
        proxy = FakeSocksProxy(refuse=True)
        try:
            with self.assertRaises(ProxyUnavailable):  # the proxy cannot reach the provider
                socks_transport(f"socks5h://127.0.0.1:{proxy.port}")("https://model.invalid/v1", {}, b"{}", 2)
        finally:
            proxy.close()

    def test_shadow_reports_provider_and_proxy_errors(self):
        import contextlib
        import io
        from unittest import mock
        from gleaner.checker import cli
        from gleaner.checker.pipeline import Snapshot
        from gleaner.checker.proxy import ProxyUnavailable
        snapshot = Snapshot(5, "ok", "ok", "ok", input_text="{}")
        with tempfile.TemporaryDirectory() as tmp:
            path = str(write_config(tmp))
            for error in (ProviderStop("config_error: http_451"), ProxyUnavailable("refused")):
                err = io.StringIO()
                with mock.patch.dict(os.environ, {"TYPESAFE_API_KEY": "k"}), \
                        mock.patch("gleaner.checker.pipeline.fetch_snapshot", return_value=snapshot), \
                        mock.patch("gleaner.checker.pipeline.judge", side_effect=error), \
                        contextlib.redirect_stderr(err):
                    code = cli.main(["--config", path, "shadow", "5"])
                self.assertEqual(code, 4)
                self.assertIn("error:", err.getvalue())
                self.assertNotIn("Traceback", err.getvalue())

    def test_region_block_stops_the_provider(self):
        def blocked(url, headers, body, timeout):
            return HttpResult(451, b'{"title": "not available in your region", "status": 451}', {})
        with self.assertRaises(ProviderStop):
            judge(_spec(), "k", "{}", transport=blocked, sleep=lambda s: None)


class ConfigTest(unittest.TestCase):
    def test_load_and_reject(self):
        with tempfile.TemporaryDirectory() as tmp:
            cfg = load(write_config(tmp))
            self.assertEqual((cfg.schema, cfg.message_table, cfg.threads), ("tdd_gleaner", "public.tdd_video_track_message", 1))
            with self.assertRaises(ConfigError):
                load(write_config(tmp, message_table="tdd_video_track_message"))
            self.assertEqual(cfg.checker.model_proxy, ())
            checker = {"name": "jev-1.14.0/test", "model": "jev-1.14.0", "questions": "questions.json"}
            proxied = load(write_config(tmp, checker=dict(checker, model_proxy="socks5h://127.0.0.1:1080")))
            self.assertEqual(proxied.checker.model_proxy, ("socks5h://127.0.0.1:1080",))
            two = ["socks5h://127.0.0.1:1080", "socks5h://127.0.0.1:1081"]
            self.assertEqual(load(write_config(tmp, checker=dict(checker, model_proxy=two))).checker.model_proxy,
                             tuple(two))
            for bad in ("http://127.0.0.1:1080", "socks5h://127.0.0.1", "socks5h://127.0.0.1:0", 1080, [],
                        ["socks5h://127.0.0.1:1080"] * 2, ["socks5h://127.0.0.1:1080", "nope"]):
                with self.assertRaises(ConfigError):
                    load(write_config(tmp, checker=dict(checker, model_proxy=bad)))
            with self.assertRaises(ConfigError):
                load(write_config(tmp, policies={"new": {"name": "x", "type": "stop", "uses_voicebank": 0.1,
                                                         "is_vocal_work": 0.1},
                                                 "stock": {"name": "y", "type": "stop", "uses_voicebank": 0.1,
                                                           "is_vocal_work": 0.1}}))


@unittest.skipUnless(HAVE_PSYCOPG, "install the checker extra")
class RequestValidationTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.cfg = load(write_config(self.tmp.name))

    def tearDown(self):
        self.tmp.cleanup()

    def test_rules(self):
        from gleaner.checker.store import RequestError, normalize_request
        base = {"request_key": "k", "source": "s", "items": [{"aid": 5}, {"aid": "5", "metadata": {"x": 1}}, {"aid": 3}]}
        req = normalize_request(base)
        self.assertEqual([i["aid"] for i in req["items"]], [5, 3])
        self.assertEqual(req["mode"], "new")
        self.assertIsNone(req["tag"])
        for tag in ("stock-2026-12", "recheck:q-v5", "a", "x" * 100):
            self.assertEqual(normalize_request(dict(base, tag=tag))["tag"], tag)
        bad = [dict(base, tag=t) for t in ("", "Stock", "-x", "a b", "x" * 101, 5)] + [dict(base, mode="stock", override="force_include"), dict(base, batch="b"),
               dict(base, items=[]), dict(base, items=[{"aid": 0}]), dict(base, extra=1),
               dict(base, policy="stock-stop-s1"), dict(base, note="x"), dict(base, override="auto"),
               dict(base, mode="recheck"), dict(base, items=[{"aid": 1}] * 1001)]
        for body in bad:
            with self.assertRaises(RequestError):
                normalize_request(body)


def schema_sql(schema: str) -> str:
    """The checker DDL, with the schema name swapped for a test schema."""
    body = (Path(__file__).resolve().parents[1] / "gleaner" / "checker" / "schema.sql").read_text("utf-8")
    line = "SET LOCAL search_path TO tdd_gleaner;"
    assert body.count(line) == 1
    return body.replace(line, f"CREATE SCHEMA {schema};\nSET LOCAL search_path TO {schema};")


@unittest.skipUnless(TEST_DSN and HAVE_PSYCOPG, "set GLEANER_CHECKER_TEST_DSN to a disposable PostgreSQL database")
class DatabaseTest(unittest.TestCase):
    def setUp(self):
        import psycopg
        from gleaner.checker.runtime import Runtime

        suffix = uuid.uuid4().hex[:8]
        self.schema, self.fx = f"gl_{suffix}", f"fx_{suffix}"
        self.admin = psycopg.connect(TEST_DSN, autocommit=True)
        self.admin.execute(schema_sql(self.schema))
        self.admin.execute(f"CREATE SCHEMA {self.fx}")
        self.admin.execute(
            f"CREATE TABLE {self.fx}.tdd_video_track_message (id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,"
            " aid bigint NOT NULL, action text NOT NULL CHECK (action IN ('include', 'untrack')),"
            " created_at timestamptz NOT NULL DEFAULT now(), decision_id bigint)")
        self.tmp = tempfile.TemporaryDirectory()
        self.config = load(write_config(
            self.tmp.name, schema=self.schema, database={"dsn": TEST_DSN},
            message_table=f"{self.fx}.tdd_video_track_message"))
        self.videos, self.probabilities = {}, {}
        self.runtime = Runtime(self.config, "test-key", emit=True, threads=1,
                               service_config={"workers": [{"id": "w", "url": "https://w.invalid"}]},
                               transport=lambda *a: model_transport(self.probabilities)(*a))
        self.log = AttemptLog()
        self.service = FakeService(self.videos, self.log)

    def tearDown(self):
        self.runtime.pool.close()
        self.admin.execute(f"DROP SCHEMA {self.schema} CASCADE")
        self.admin.execute(f"DROP SCHEMA {self.fx} CASCADE")
        self.admin.close()
        self.tmp.cleanup()

    # helpers

    def video(self, aid, voice, work, title=None):
        title = title or f"v{aid}"
        self.videos[aid] = title
        self.probabilities[title] = (voice, work)

    def submit(self, key, aids, **fields):
        from gleaner.checker import store
        body = {"request_key": key, "source": fields.pop("source", "test"),
                "items": [{"aid": a, "metadata": {"seen": key}} for a in aids], **fields}
        with self.runtime.pool.connection() as conn:
            return store.submit(conn, self.runtime.ctx, store.normalize_request(body))

    def drain(self):
        while self.runtime.work_once(self.service, self.log):
            pass

    def emit(self):
        from gleaner.checker import store
        with self.runtime.pool.connection() as conn:
            return store.emit_some(conn, self.runtime.ctx)

    def messages(self):
        return [tuple(r) for r in self.admin.execute(
            f"SELECT aid, action FROM {self.fx}.tdd_video_track_message ORDER BY id").fetchall()]

    def q(self, sql, *params):
        self.admin.execute(f"SET search_path TO {self.schema}")
        return self.admin.execute(sql, params).fetchall()

    # tests

    def test_new_candidates_include_once_and_coalesce(self):
        self.video(11, 0.9, 0.9)
        self.video(12, 0.9, 0.1)
        status, first = self.submit("fetcher-a:1", [11, 12])
        self.assertEqual((status, first["queued"]), (202, 2))
        status, second = self.submit("fetcher-b:1", [11], source="other")
        self.assertEqual(second["coalesced"], 1)
        self.drain()
        self.assertEqual(self.service.calls, 4)  # one fetch per video despite two requests
        self.assertEqual(self.q("SELECT count(*) FROM judgment")[0][0], 2)
        self.assertEqual(self.emit(), 1)
        self.assertEqual(self.messages(), [(11, "include")])
        # A later suggestion reuses the decision; the request is still kept.
        status, third = self.submit("fetcher-c:1", [11, 12])
        self.assertEqual(third["reused"], 2)
        self.drain()
        self.assertEqual(self.service.calls, 4)
        self.assertEqual(self.q("SELECT count(*) FROM request_item WHERE aid = 11")[0][0], 3)

    def test_request_key_is_idempotent(self):
        self.video(21, 0.9, 0.9)
        status, a = self.submit("k", [21])
        status2, b = self.submit("k", [21])
        self.assertEqual((status, status2, a), (202, 200, b))
        from gleaner.checker.store import Conflict
        with self.assertRaises(Conflict):
            self.submit("k", [21, 22])
        with self.assertRaises(Conflict):
            self.submit("k", [21], tag="other")
        self.assertEqual(self.q("SELECT count(*) FROM job")[0][0], 1)

    def test_stock_stop_once_then_force_include(self):
        for aid, voice, work in ((41, 0.05, 0.9), (42, 0.9, 0.9), (43, 0.5, 0.01)):
            self.video(aid, voice, work)
        self.submit("stock:1", [41, 42, 43], mode="stock")
        self.drain()
        self.emit()
        self.assertEqual(self.messages(), [(41, "untrack"), (43, "untrack")])
        _, again = self.submit("stock:2", [41, 42, 43], mode="stock")
        self.assertEqual(again["skipped"], 3)  # judged once
        # An administrator restores 41.
        self.videos[41] = api_error("video_view", "timeout")  # a failed fetch does not block force_include
        _, forced = self.submit("admin:1", [41], override="force_include", source="admin")
        self.assertEqual(forced["queued"], 1)
        self.drain()
        self.emit()
        self.assertEqual(self.messages()[-1], (41, "include"))
        self.assertEqual(self.q("SELECT override FROM video_state WHERE aid = 41")[0][0], "force_include")

    def test_force_include_on_uncollected_video(self):
        self.video(51, 0.0, 0.0)
        _, result = self.submit("admin:2", [51], override="force_include")
        self.drain()
        self.emit()
        self.assertEqual(self.messages(), [(51, "include")])
        judged = self.q("SELECT j.status FROM judgment j JOIN snapshot s ON s.id = j.snapshot_id WHERE s.aid = 51")
        self.assertEqual(judged, [("ok",)])  # still fetched and judged, for the record

    def test_emit_needs_only_insert_on_the_message_table(self):
        # The production role owns the checker schema and may only INSERT these
        # columns into the message table: no SELECT, so no RETURNING.
        role = f"{self.schema}_role"
        self.admin.execute(f"CREATE ROLE {role} NOLOGIN")
        try:
            self.admin.execute(f"ALTER SCHEMA {self.schema} OWNER TO {role}")
            for (table,) in self.admin.execute(
                    "SELECT tablename FROM pg_tables WHERE schemaname = %s", (self.schema,)).fetchall():
                self.admin.execute(f"ALTER TABLE {self.schema}.{table} OWNER TO {role}")
            self.admin.execute(f"GRANT USAGE ON SCHEMA {self.fx} TO {role}")
            self.admin.execute(f"GRANT INSERT (aid, action, decision_id) ON {self.fx}.tdd_video_track_message TO {role}")
            self.video(71, 0.9, 0.9)
            self.submit("k", [71])
            self.drain()
            from gleaner.checker import store
            with self.runtime.pool.connection() as conn:
                conn.execute(f"SET ROLE {role}")
                try:
                    self.assertEqual(store.emit_some(conn, self.runtime.ctx), 1)
                finally:
                    conn.execute("RESET ROLE")
            self.assertEqual(self.messages(), [(71, "include")])
        finally:
            self.admin.execute(f"DROP SCHEMA {self.schema} CASCADE")
            self.admin.execute(f"CREATE SCHEMA {self.schema}")  # tearDown drops it again
            self.admin.execute(f"DROP OWNED BY {role}")
            self.admin.execute(f"DROP ROLE {role}")

    def test_unavailable_and_retries(self):
        self.videos[61] = api_error("video_view", "unavailable", api_code=-404)
        self.videos[62] = api_error("video_view", "timeout")
        self.submit("k", [61, 62])
        self.drain()
        reasons = dict(self.q("SELECT aid, reason FROM decision ORDER BY aid"))
        self.assertEqual(reasons, {61: "unavailable", 62: "fetch_failed"})
        self.assertEqual(self.q("SELECT count(*) FROM snapshot WHERE aid = 62")[0][0], 2)  # max_tries = 2
        self.assertEqual(self.emit(), 0)

    @staticmethod
    def store_stats(conn):
        from gleaner.checker.store.views import stats
        return stats(conn)

    def job_row(self, aid):
        return self.q("SELECT status, tries, rate_limits, not_before - now() FROM job WHERE aid = %s"
                      " ORDER BY id DESC LIMIT 1", aid)[0]

    def make_ready(self, aid):
        self.admin.execute(f"UPDATE {self.schema}.job SET not_before = now() WHERE aid = %s AND status = 'pending'",
                           (aid,))

    def test_rate_limited_job_waits_then_finishes(self):
        self.video(65, 0.01, 0.01)
        self.service.tags[65] = api_error("video_tags", "http_error", 412)
        self.submit("stock:1", [65], mode="stock")
        self.drain()
        status, tries, limits, wait = self.job_row(65)
        self.assertEqual((status, tries, limits), ("pending", 0, 1))  # no try used
        self.assertTrue(269 <= wait.total_seconds() <= 330)
        self.assertEqual(self.q("SELECT count(*) FROM decision WHERE aid = 65"), [(0,)])
        self.assertEqual(self.q("SELECT tags_outcome FROM snapshot WHERE aid = 65"), [("rate_limited",)])
        guards = self.runtime.guards.snapshot()
        self.assertEqual((guards["recent_failure_rate"], guards["rate_limited_for_s"]), (None, 0.0))
        self.assertEqual(guards["rate_limits"]["video_tags"]["limited_calls"], 1)
        with self.runtime.pool.connection() as conn:
            self.assertEqual(self.store_stats(conn)["rate_limited_jobs"],
                             {"waiting": 1, "succeeded_after_wait": 0, "exhausted": 0})
        del self.service.tags[65]
        self.make_ready(65)
        self.drain()
        self.emit()
        self.assertEqual(self.messages(), [(65, "untrack")])
        self.assertEqual(self.q("SELECT stock_judged_at IS NOT NULL FROM video_state WHERE aid = 65"), [(True,)])
        with self.runtime.pool.connection() as conn:
            self.assertEqual(self.store_stats(conn)["rate_limited_jobs"],
                             {"waiting": 0, "succeeded_after_wait": 1, "exhausted": 0})

    def test_rate_limits_exhaust_after_the_last_wait(self):
        self.video(66, 0.9, 0.9)
        self.videos[66] = api_error("video_view", "http_error", 412)
        self.submit("fetcher:1", [66])
        for count, delay in enumerate((300, 1800, 7200, 21600, 86400), 1):
            self.drain()
            status, _, limits, wait = self.job_row(66)
            self.assertEqual((status, limits), ("pending", count))
            self.assertTrue(delay * 0.9 - 2 <= wait.total_seconds() <= delay * 1.1)
            self.make_ready(66)
        self.drain()
        self.assertEqual(self.job_row(66)[:3], ("done", 1, 6))  # only the final claim used a try
        self.assertEqual(self.q("SELECT action, reason FROM decision WHERE aid = 66"), [("none", "fetch_failed")])
        with self.runtime.pool.connection() as conn:
            self.assertEqual(self.store_stats(conn)["rate_limited_jobs"]["exhausted"], 1)
        self.video(66, 0.9, 0.9)  # reachable again: a new request starts over
        _, again = self.submit("fetcher:2", [66])
        self.assertEqual(again["queued"], 1)
        self.drain()
        self.emit()
        self.assertEqual(self.messages(), [(66, "include")])

    def test_override_wakes_a_job_waiting_out_rate_limits(self):
        self.videos[68] = api_error("video_view", "http_error", 412)
        self.submit("evocalrank:1", [68])
        for _ in range(4):
            self.drain()
            self.make_ready(68)
        self.drain()  # rate limit 5: waits about a day
        self.assertEqual(self.job_row(68)[2], 5)
        self.assertGreater(self.job_row(68)[3].total_seconds(), 20 * 3600)
        _, forced = self.submit("admin:1", [68], override="force_include")
        self.assertEqual(forced["coalesced"], 1)
        self.drain()
        self.emit()
        self.assertEqual(self.q("SELECT reason FROM decision WHERE aid = 68"), [("force_include",)])
        self.assertEqual(self.messages(), [(68, "include")])

    def test_override_does_not_wait_for_rate_limits(self):
        self.videos[67] = api_error("video_view", "http_error", 412)
        self.submit("admin:1", [67], override="force_include")
        self.drain()
        self.emit()
        self.assertEqual(self.q("SELECT reason FROM decision WHERE aid = 67"), [("force_include",)])
        self.assertEqual(self.messages(), [(67, "include")])

    def test_failed_decisions_are_not_reused(self):
        self.videos[63] = api_error("video_view", "timeout")
        self.submit("fetcher-a:1", [63])
        self.drain()
        self.assertEqual(self.q("SELECT reason FROM decision WHERE aid = 63"), [("fetch_failed",)])
        self.video(63, 0.9, 0.9)  # the video can be fetched now
        _, again = self.submit("fetcher-b:1", [63])
        self.assertEqual((again["queued"], again["reused"]), (1, 0))
        self.drain()
        self.emit()
        self.assertEqual(self.messages(), [(63, "include")])
        _, third = self.submit("fetcher-c:1", [63])
        self.assertEqual(third["reused"], 1)  # a content verdict is reused

    def test_new_and_stock_each_apply_their_policy(self):
        self.video(64, 0.01, 0.02)  # rejected as new, stopped as stock
        _, new = self.submit("fetcher:1", [64])
        _, stock = self.submit("stock:1", [64], mode="stock")
        self.assertEqual((new["queued"], stock["queued"], stock["coalesced"]), (1, 1, 0))
        _, again = self.submit("fetcher:2", [64])
        self.assertEqual(again["coalesced"], 1)  # same purpose shares the job
        self.drain()
        self.emit()
        self.assertEqual(sorted(self.q("SELECT reason FROM decision WHERE aid = 64")),
                         [("policy_reject",), ("policy_stop",)])
        self.assertEqual(self.messages(), [(64, "untrack")])
        self.assertIsNotNone(self.q("SELECT stock_judged_at FROM video_state WHERE aid = 64")[0][0])

    def test_job_keeps_the_policy_it_was_queued_with(self):
        self.video(65, 0.2, 0.2)  # passes 0.15, fails the configured 0.25
        self.submit("k", [65])
        self.q("INSERT INTO policy (name, rule, rule_sha256) VALUES ('include-old-0.15',"
               " '{\"type\": \"include\", \"uses_voicebank\": 0.15, \"is_vocal_work\": 0.15}', 'old') RETURNING id")
        self.q("UPDATE job SET policy_id = (SELECT id FROM policy WHERE name = 'include-old-0.15') WHERE aid = 65 RETURNING id")
        self.drain()
        self.assertEqual(self.q("SELECT d.reason, p.name FROM decision d JOIN policy p ON p.id = d.policy_id"),
                         [("policy_include", "include-old-0.15")])

    def test_emitter_reconnects_after_losing_its_connection(self):
        import time
        self.video(66, 0.9, 0.9)
        self.video(67, 0.9, 0.9)
        self.submit("k1", [66])
        self.drain()
        thread = threading.Thread(target=self.runtime.emitter_loop, daemon=True)
        thread.start()
        try:
            self.wait_for(lambda: len(self.messages()) == 1)
            pid = self.admin.execute("SELECT pid FROM pg_locks WHERE locktype = 'advisory' AND granted").fetchone()[0]
            self.admin.execute("SELECT pg_terminate_backend(%s)", (pid,))
            self.submit("k2", [67])
            self.drain()
            self.wait_for(lambda: len(self.messages()) == 2, timeout=20)
            new_pid = self.admin.execute(
                "SELECT pid FROM pg_locks WHERE locktype = 'advisory' AND granted").fetchone()[0]
            self.assertNotEqual(pid, new_pid)  # the lock was taken again on a new connection
        finally:
            self.runtime.stop.set()
            thread.join(10)
        self.assertEqual(self.messages(), [(66, "include"), (67, "include")])

    def wait_for(self, check, timeout=10):
        import time
        deadline = time.monotonic() + timeout
        while not check():
            if time.monotonic() > deadline:
                self.fail("timed out")
            time.sleep(0.2)

    def test_override_then_new_jobs_are_claimed_before_stock(self):
        from gleaner.checker import store
        self.submit("stock", [81, 82], mode="stock")
        self.submit("new", [83])
        self.submit("force", [84], override="force_include")
        with self.runtime.pool.connection() as conn:
            order = [store.claim(conn, 60).aid for _ in range(4)]
        self.assertEqual(order, [84, 83, 81, 82])

    def test_shutdown_releases_a_job_stuck_in_a_call(self):
        import time
        self.video(91, 0.9, 0.9)
        self.submit("k", [91])
        entered, unblock = threading.Event(), threading.Event()

        def stuck(*args):
            entered.set()
            unblock.wait(10)
            raise OSError("cut off")

        closed = threading.Event()

        def close():  # closing a connection mid-read can block with no timeout
            closed.set()
            unblock.wait(10)

        stuck.close = close
        self.runtime.transport = stuck

        def work():
            try:
                self.runtime.work_once(self.service, self.log)
            except Exception:
                pass  # the pool is closed under it, as when the process exits

        thread = threading.Thread(target=work, daemon=True)
        thread.start()
        self.runtime.threads_started.append(thread)
        self.assertTrue(entered.wait(10))
        started = time.monotonic()
        self.runtime.shutdown(grace=0.5)
        self.assertLess(time.monotonic() - started, 5)
        self.assertFalse(closed.is_set())
        self.assertEqual(self.q("SELECT status, tries, claim_token, not_before <= now() FROM job"),
                         [("pending", 0, None, True)])
        unblock.set()
        thread.join(10)

    def test_clean_shutdown_closes_model_connections(self):
        closed = []
        transport = lambda *a: model_transport(self.probabilities)(*a)
        transport.close = lambda: closed.append(1)
        self.runtime.transport = transport
        self.runtime.shutdown(grace=0.5)
        self.assertEqual(closed, [1])

    def test_shutdown_keeps_the_newer_claim_of_a_reclaimed_job(self):
        from gleaner.checker import store
        self.video(92, 0.9, 0.9)
        self.submit("k", [92])
        gates = {}

        def hold(claim, service, log):
            gate = gates.setdefault(threading.current_thread().name, (threading.Event(), threading.Event()))
            gate[0].set()
            gate[1].wait(10)
            return True

        self.runtime._process = hold
        a = threading.Thread(target=self.runtime.work_once, args=(self.service, self.log), name="a", daemon=True)
        a.start()
        self.wait_for(lambda: "a" in gates and gates["a"][0].is_set())
        self.admin.execute(f"UPDATE {self.schema}.job SET lease_until = now() - interval '1 second'")
        b = threading.Thread(target=self.runtime.work_once, args=(self.service, self.log), name="b", daemon=True)
        b.start()
        self.wait_for(lambda: "b" in gates and gates["b"][0].is_set())
        gates["a"][1].set()  # the stale worker finishes first
        a.join(10)
        self.assertEqual(len(self.runtime.active), 1)
        self.runtime.threads_started.append(b)
        self.runtime.shutdown(grace=0.2)
        self.assertEqual(self.q("SELECT status, tries FROM job"), [("pending", 1)])
        gates["b"][1].set()
        b.join(10)

    def test_release_is_bounded_and_skips_lost_claims(self):
        import time
        from gleaner.checker import store
        self.video(93, 0.9, 0.9)
        self.video(94, 0.9, 0.9)
        self.submit("k", [93, 94])
        with self.runtime.pool.connection() as conn:
            first, second = store.claim(conn, 60), store.claim(conn, 60)
            lost = store.Claim(second.job_id, second.aid, str(uuid.uuid4()), second.tries)
            self.assertEqual(store.release_unfinished(conn, [first, lost], 1000), 1)
            import psycopg
            locker = psycopg.connect(TEST_DSN)  # holds the row lock in an open transaction
            try:
                locker.execute(f"SELECT 1 FROM {self.schema}.job WHERE id = %s FOR UPDATE", (second.job_id,))
                started = time.monotonic()
                with self.assertRaises(Exception):
                    store.release_unfinished(conn, [second], 200)
                self.assertLess(time.monotonic() - started, 3)
            finally:
                locker.close()
        self.assertEqual(self.q("SELECT aid, status FROM job ORDER BY aid"), [(93, "pending"), (94, "running")])

    def test_lost_lease_keeps_archive_only(self):
        from gleaner.checker import store
        self.video(71, 0.9, 0.9)
        self.submit("k", [71])
        with self.runtime.pool.connection() as conn:
            stale = store.claim(conn, 60)
            conn.execute("UPDATE job SET lease_until = now() - interval '1 second'")
            fresh = store.claim(conn, 60)
            snap = fetch_snapshot(self.service, self.log, 71)
            self.assertEqual(store.complete(conn, self.runtime.ctx, stale, snap, None), "lost")
            self.assertEqual(store.complete(conn, self.runtime.ctx, fresh, snap, None), "done")
        self.assertEqual(self.q("SELECT count(*) FROM decision")[0][0], 1)

    def test_proxy_outage_pauses_without_using_tries(self):
        from gleaner.checker.proxy import ProxyUnavailable

        def down(url, headers, body, timeout):
            raise ProxyUnavailable("ConnectionRefusedError")

        self.video(82, 0.9, 0.9)
        self.submit("k", [82])
        self.runtime.transport = down
        self.assertTrue(self.runtime.work_once(self.service, self.log))
        self.assertFalse(self.runtime.guards.can_work())  # everyone waits for the proxy
        self.assertEqual(self.q("SELECT status, tries FROM job")[0], ("pending", 0))
        self.assertEqual(self.q("SELECT count(*) FROM decision")[0][0], 0)
        self.assertEqual(self.runtime.guards.model_calls, 0)  # the refused attempt is not a call
        # The proxy comes back: the job is judged normally.
        self.runtime.transport = lambda *a: model_transport(self.probabilities)(*a)
        self.runtime.guards.proxy_until = 0.0
        self.q("UPDATE job SET not_before = now() RETURNING id")
        self.drain()
        self.assertEqual(self.q("SELECT reason FROM decision WHERE aid = 82"), [("policy_include",)])
        self.assertEqual(self.runtime.guards.proxy_backoff, 0.0)

    def test_one_rate_limited_video_does_not_pause_workers(self):
        self.videos[81] = api_error("video_view", "http_error", 412)
        self.video(82, 0.9, 0.9)
        self.submit("k", [81, 82])
        self.drain()
        self.assertTrue(self.runtime.guards.can_work())
        self.assertEqual(self.q("SELECT aid, status, tries, rate_limits FROM job ORDER BY aid"),
                         [(81, "pending", 0, 1), (82, "done", 1, 0)])

    def test_http_api(self):
        from gleaner.checker.api import make_server
        server = make_server(self.runtime, "127.0.0.1", 0)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        base = f"http://127.0.0.1:{server.server_address[1]}"
        try:
            self.video(91, 0.9, 0.9)
            body = json.dumps({"request_key": "http:1", "source": "fetcher", "tag": "trial-1",
                               "items": [{"aid": 91}]}).encode()
            req = urllib.request.Request(base + "/v1/requests", body, {"Content-Type": "application/json"})
            with urllib.request.urlopen(req) as resp:
                self.assertEqual(resp.status, 202)
                request_id = json.load(resp)["request_id"]
            self.drain()
            self.emit()
            with urllib.request.urlopen(f"{base}/v1/requests/{request_id}") as resp:
                view = json.load(resp)
            self.assertEqual(view["items"][0]["action"], "include")
            self.assertEqual(view["tag"], "trial-1")
            with urllib.request.urlopen(f"{base}/v1/videos/91") as resp:
                video = json.load(resp)
            self.assertIsNotNone(video["decisions"][0]["emitted_at"])
            bad = urllib.request.Request(base + "/v1/requests", b"{}", {"Content-Type": "application/json"})
            with self.assertRaises(urllib.error.HTTPError) as caught:
                urllib.request.urlopen(bad)
            self.assertEqual(caught.exception.code, 400)
            caught.exception.close()
            with urllib.request.urlopen(f"{base}/v1/stats") as resp:
                self.assertEqual(json.load(resp)["jobs"], {"done": 1})
        finally:
            server.shutdown()
            server.server_close()


if __name__ == "__main__":
    unittest.main()
