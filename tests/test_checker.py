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
from gleaner.checker.pipeline import AttemptLog, RateLimited, fetch_snapshot, judge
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

    def __init__(self, videos, log):
        self.videos, self.log, self.calls = videos, log, 0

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
        self.assertEqual(d.decide("new", None, d.State("auto", "untrack"), "ok", "ok", good, NEW),
                         ("none", "already_untracked"))
        self.assertEqual(d.decide("new", None, d.State("force_exclude"), "ok", "ok", good, NEW),
                         ("none", "override_blocks"))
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
        self.assertEqual(d.decide("stock", None, d.State("force_include"), "ok", "ok",
                                  {"uses_voicebank": 0.0, "is_vocal_work": 0.0}, STOP), ("none", "override_blocks"))

    def test_override_ignores_failures(self):
        self.assertEqual(d.decide("override", "force_include", d.State("auto", "include"), "failed", None, None, NEW),
                         ("include", "force_include"))
        self.assertEqual(d.decide("override", "force_exclude", d.State(), "ok", "ok", {}, NEW),
                         ("untrack", "force_exclude"))

    def test_recheck_only_changes(self):
        low = {"uses_voicebank": 0.01, "is_vocal_work": 0.9}
        self.assertEqual(d.decide("recheck", None, d.State(), "ok", "ok", low, STOP), ("untrack", "recheck_stop"))
        self.assertEqual(d.decide("recheck", None, d.State("auto", "untrack"), "ok", "ok", low, STOP),
                         ("none", "recheck_unchanged"))
        high = {"uses_voicebank": 0.9, "is_vocal_work": 0.9}
        self.assertEqual(d.decide("recheck", None, d.State("auto", "untrack"), "ok", "ok", high, STOP),
                         ("include", "recheck_include"))
        self.assertEqual(d.decide("recheck", None, d.State("force_include"), "ok", "ok", low, STOP),
                         ("none", "override_blocks"))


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
        with self.assertRaises(RateLimited):
            fetch_snapshot(service, log, 3)
        failed = fetch_snapshot(service, log, 4)
        self.assertEqual((failed.status, failed.transient), ("failed", True))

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


class ConfigTest(unittest.TestCase):
    def test_load_and_reject(self):
        with tempfile.TemporaryDirectory() as tmp:
            cfg = load(write_config(tmp))
            self.assertEqual((cfg.schema, cfg.message_table, cfg.threads), ("tdd_gleaner", "public.tdd_video_track_message", 1))
            with self.assertRaises(ConfigError):
                load(write_config(tmp, message_table="tdd_video_track_message"))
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
        req = normalize_request(base, self.cfg)
        self.assertEqual([i["aid"] for i in req["items"]], [5, 3])
        self.assertEqual(req["mode"], "new")
        bad = [dict(base, mode="stock"), dict(base, mode="stock", batch="b", override="force_include"),
               dict(base, items=[]), dict(base, items=[{"aid": 0}]), dict(base, extra=1),
               dict(base, policy="stock-stop-s1"), dict(base, items=[{"aid": 1}] * 1001)]
        for body in bad:
            with self.assertRaises(RequestError):
                normalize_request(body, self.cfg)


@unittest.skipUnless(TEST_DSN and HAVE_PSYCOPG, "set GLEANER_CHECKER_TEST_DSN to a disposable PostgreSQL database")
class DatabaseTest(unittest.TestCase):
    def setUp(self):
        import psycopg
        from gleaner.checker.cli import schema_sql
        from gleaner.checker.service import Runtime

        suffix = uuid.uuid4().hex[:8]
        self.schema, self.fx = f"gl_{suffix}", f"fx_{suffix}"
        self.admin = psycopg.connect(TEST_DSN, autocommit=True)
        self.admin.execute(schema_sql(self.schema))
        self.admin.execute(f"CREATE SCHEMA {self.fx}")
        self.admin.execute(f"CREATE TABLE {self.fx}.tdd_video (aid bigint PRIMARY KEY, tid integer)")
        self.admin.execute(f"CREATE TABLE {self.fx}.tdd_video_record_latest (aid bigint PRIMARY KEY, view integer)")
        self.admin.execute(
            f"CREATE TABLE {self.fx}.tdd_video_track_message (id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,"
            " aid bigint NOT NULL, action text NOT NULL CHECK (action IN ('include', 'untrack')),"
            " created_at timestamptz NOT NULL DEFAULT now(), decision_id bigint)")
        self.tmp = tempfile.TemporaryDirectory()
        self.config = load(write_config(
            self.tmp.name, schema=self.schema, database={"dsn": TEST_DSN},
            message_table=f"{self.fx}.tdd_video_track_message", video_table=f"{self.fx}.tdd_video",
            latest_table=f"{self.fx}.tdd_video_record_latest"))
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
            return store.submit(conn, self.runtime.ctx, store.normalize_request(body, self.config))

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
        self.assertEqual(self.q("SELECT count(*) FROM job")[0][0], 1)

    def test_already_collected_is_not_judged(self):
        self.admin.execute(f"INSERT INTO {self.fx}.tdd_video VALUES (31, 30)")
        _, result = self.submit("k", [31])
        self.assertEqual(result["already_collected"], 1)
        self.assertFalse(self.runtime.work_once(self.service, self.log))

    def test_stock_stop_once_then_force_include_and_rollback(self):
        for aid, voice, work in ((41, 0.05, 0.9), (42, 0.9, 0.9), (43, 0.5, 0.01)):
            self.admin.execute(f"INSERT INTO {self.fx}.tdd_video VALUES ({aid}, 30)")
            self.admin.execute(f"INSERT INTO {self.fx}.tdd_video_record_latest VALUES ({aid}, {aid * 100})")
            self.video(aid, voice, work)
        self.submit("stock:1", [41, 42, 43], mode="stock", batch="stock-test")
        self.drain()
        self.emit()
        self.assertEqual(self.messages(), [(41, "untrack"), (43, "untrack")])
        _, again = self.submit("stock:2", [41, 42, 43], mode="stock", batch="stock-test")
        self.assertEqual(again["skipped"], 3)  # judged once
        # An administrator restores 41, even though it is already collected.
        self.videos[41] = api_error("video_view", "timeout")  # a failed fetch does not block force_include
        _, forced = self.submit("admin:1", [41], override="force_include", source="admin")
        self.assertEqual(forced["queued"], 1)
        self.drain()
        self.emit()
        self.assertEqual(self.messages()[-1], (41, "include"))
        self.assertEqual(self.q("SELECT override FROM video_state WHERE aid = 41")[0][0], "force_include")
        preview = self.preview("stock-test")
        self.assertEqual(preview["changes"][0]["aid"], 43)  # most viewed first
        self.assertIn({"action": "untrack", "reason": "policy_stop", "count": 2}, preview["decisions"])
        # Rollback reverses 43 only: 41 was changed later by the override.
        from gleaner.checker import store
        with self.runtime.pool.connection() as conn:
            result = store.rollback(conn, self.runtime.ctx, "stock-test", "operator", "test")
            again = store.rollback(conn, self.runtime.ctx, "stock-test", "operator", "test")
        self.assertEqual((result["reversed"], result["skipped_changed_later"]), (1, 1))
        self.assertEqual(again["reversed"], 0)
        self.emit()
        self.assertEqual(self.messages()[-1], (43, "include"))

    def preview(self, name):
        from gleaner.checker import store
        with self.runtime.pool.connection() as conn:
            return store.batch_preview(conn, self.runtime.ctx, name)

    def test_force_include_on_uncollected_video(self):
        self.video(51, 0.0, 0.0)
        _, result = self.submit("admin:2", [51], override="force_include")
        self.drain()
        self.emit()
        self.assertEqual(self.messages(), [(51, "include")])
        judged = self.q("SELECT j.status FROM judgment j JOIN snapshot s ON s.id = j.snapshot_id WHERE s.aid = 51")
        self.assertEqual(judged, [("ok",)])  # still fetched and judged, for the record

    def test_unavailable_and_retries(self):
        self.videos[61] = api_error("video_view", "unavailable", api_code=-404)
        self.videos[62] = api_error("video_view", "timeout")
        self.submit("k", [61, 62])
        self.drain()
        reasons = dict(self.q("SELECT aid, reason FROM decision ORDER BY aid"))
        self.assertEqual(reasons, {61: "unavailable", 62: "fetch_failed"})
        self.assertEqual(self.q("SELECT count(*) FROM snapshot WHERE aid = 62")[0][0], 2)  # max_tries = 2
        self.assertEqual(self.emit(), 0)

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

    def test_rate_limit_releases_without_counting(self):
        self.videos[81] = api_error("video_view", "http_error", 412)
        self.submit("k", [81])
        self.assertTrue(self.runtime.work_once(self.service, self.log))
        self.assertFalse(self.runtime.guards.can_work())
        self.assertEqual(self.q("SELECT status, tries FROM job")[0], ("pending", 0))

    def test_http_api(self):
        from gleaner.checker.api import make_server
        server = make_server(self.runtime, "127.0.0.1", 0)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        base = f"http://127.0.0.1:{server.server_address[1]}"
        try:
            self.video(91, 0.9, 0.9)
            body = json.dumps({"request_key": "http:1", "source": "fetcher", "items": [{"aid": 91}]}).encode()
            req = urllib.request.Request(base + "/v1/requests", body, {"Content-Type": "application/json"})
            with urllib.request.urlopen(req) as resp:
                self.assertEqual(resp.status, 202)
                request_id = json.load(resp)["request_id"]
            self.drain()
            self.emit()
            with urllib.request.urlopen(f"{base}/v1/requests/{request_id}") as resp:
                view = json.load(resp)
            self.assertEqual(view["items"][0]["action"], "include")
            with urllib.request.urlopen(f"{base}/v1/videos/91") as resp:
                video = json.load(resp)
            self.assertIsNotNone(video["decisions"][0]["message_id"])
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
