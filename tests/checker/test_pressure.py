"""Bounded database use and load-shedding signals for Checker clients."""

import json
import threading
import urllib.error
import urllib.request
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import ExitStack
from unittest.mock import patch

from tests.checker.database import DatabaseCase


class PressureTest(DatabaseCase):
    def serve(self):
        from gleaner.checker.api import make_server
        server = make_server(self.runtime, "127.0.0.1", 0)
        self.addCleanup(server.server_close)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.shutdown)
        self.base = f"http://127.0.0.1:{server.server_port}/v1/"

    def read(self, route):
        with urllib.request.urlopen(self.base + route, timeout=5) as response:
            return json.load(response)

    def test_idle_workers_share_one_poll_until_the_next_interval(self):
        from gleaner.checker import store
        with patch.object(store, "claim", return_value=None) as claim:
            with ThreadPoolExecutor(max_workers=20) as workers:
                results = list(workers.map(lambda _: self.runtime.work_once(None, None, poll=True), range(80)))
            self.assertFalse(any(results))
            self.assertEqual(claim.call_count, 1)
            self.runtime.next_poll = 0
            self.assertFalse(self.runtime.work_once(None, None, poll=True))
            self.assertEqual(claim.call_count, 2)

    def test_status_reads_open_work_during_a_blocked_scan(self):
        from gleaner.checker import store
        self.serve()
        self.video(1, .9, .9)
        self.submit("done", [1])
        self.drain()
        self.submit("pending", [2, 3, 4])
        self.q("UPDATE job SET rate_limits=1, not_before=now()+interval '1 hour' WHERE aid=2 RETURNING id")
        with self.runtime.pool.connection() as conn:
            store.claim(conn, 60)
        self.runtime.guards.pause("test", "stop")
        entered, release, joined = threading.Event(), threading.Event(), threading.Event()

        class SharedScan(Future):
            def result(self, *args, **kwargs):
                if not self.done():
                    joined.set()
                return super().result(*args, **kwargs)

        original = store.stats

        def blocked(conn):
            entered.set()
            if not release.wait(5):
                raise AssertionError("status waited for the scan")
            return original(conn)

        with patch.object(store, "stats", side_effect=blocked) as scan, ThreadPoolExecutor(2) as workers, \
                patch("gleaner.checker.api.Future", SharedScan):
            full = workers.submit(self.read, "stats")
            try:
                self.assertTrue(entered.wait(3))
                concurrent = workers.submit(self.read, "stats")
                self.assertTrue(joined.wait(3))
                status = self.read("status")
                self.assertEqual(status["jobs"], {"pending": 2, "running": 1})
                self.assertEqual(status["jobs_ready"], 1)
                self.assertEqual(status["emission_queue"], 1)
                self.assertEqual(status["rate_limited_jobs"], {"waiting": 1})
                self.assertEqual(status["process"]["paused"], {"test": "stop"})
                self.assertEqual(status["pool"]["pool_max"], self.config.pool_max_size)
                db = status["database"]
                self.assertGreaterEqual(db["clients"], 3)
                self.assertEqual(db["ordinary_free"], max(0, db["ordinary_capacity"] - db["clients"]))
                self.assertNotIn("judgments", status)
                self.assertEqual(self.read("health"), {"ok": True})
                self.assertEqual(scan.call_count, 1)
            finally:
                release.set()
            self.assertEqual(full.result()["jobs"]["done"], 1)
            self.assertEqual(concurrent.result()["jobs"], full.result()["jobs"])
            self.read("stats")
            self.assertEqual(scan.call_count, 2)

    def test_busy_pool_and_locked_queue_fail_closed_then_recover(self):
        from psycopg import connect
        self.serve()
        with ExitStack() as stack:
            for _ in range(self.config.pool_max_size):
                stack.enter_context(self.runtime.pool.connection())
            with self.assertRaises(urllib.error.HTTPError) as error:
                self.read("health")
            self.assertEqual(error.exception.code, 503)
            error.exception.close()
        with connect(self.config.dsn) as blocker:
            blocker.execute(f"LOCK TABLE {self.schema}.job IN ACCESS EXCLUSIVE MODE")
            with self.assertRaises(urllib.error.HTTPError) as error:
                self.read("status")
            self.assertEqual(error.exception.code, 503)
            error.exception.close()
        self.assertEqual(self.read("status")["jobs_ready"], 0)
        self.assertEqual(self.read("health"), {"ok": True})
