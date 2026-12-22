import json
import tempfile
import unittest

from gleaner.checker.config import ConfigError, load
from gleaner.checker.pipeline import AttemptLog, fetch_snapshot, judge
from gleaner.lab.providers import HttpResult
from tests.checker.fixtures import HAVE_PSYCOPG, FakeService, api_error, checker_spec, model_transport, write_config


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
        self.assertEqual((failed.status, failed.transient, failed.refused), ("failed", True, False))
        service.videos[8] = api_error("video_view", "api_error", api_code=-403)
        refused = fetch_snapshot(service, log, 8)
        self.assertEqual((refused.status, refused.view_code, refused.transient, refused.refused),
                         ("failed", -403, False, True))
        service.videos[9] = api_error("video_view", "http_error", 404)
        permanent = fetch_snapshot(service, log, 9)
        self.assertEqual((permanent.status, permanent.transient), ("failed", False))
        service.videos[10] = api_error("video_view", "http_error", 502)
        self.assertTrue(fetch_snapshot(service, log, 10).transient)
        service.videos[11] = api_error("video_view", "api_error", api_code=-400)
        self.assertFalse(fetch_snapshot(service, log, 11).transient)
        service.videos[12] = api_error("video_view", "api_error", api_code=-500)
        self.assertTrue(fetch_snapshot(service, log, 12).transient)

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

        spec = checker_spec()
        j = judge(spec, "k", json.dumps({"title": "a", "desc": "", "tags": []}), transport=flaky, sleep=lambda s: None)
        self.assertEqual((j.status, j.attempts, j.probabilities), ("ok", 2, {"uses_voicebank": 0.5, "is_vocal_work": 0.6}))
        self.assertAlmostEqual(j.cost_usd, 100 * 0.042 / 1e6)

    def test_every_attempt_is_counted(self):
        sent, counted = [], []

        def busy(url, headers, body, timeout):
            sent.append(1)
            return HttpResult(503, b"busy", {})

        j = judge(checker_spec(), "k", "{}", transport=busy, sleep=lambda s: None, on_call=lambda: counted.append(1))
        self.assertEqual((j.status, len(sent), len(counted)), ("server_error", 3, 3))

    def test_removed_spending_caps_are_rejected(self):
        with tempfile.TemporaryDirectory() as d:
            path = write_config(d, guards={"max_cost_usd": None, "failure_window": 500})
            with self.assertRaisesRegex(ConfigError, "max_cost_usd no longer exist"):
                load(path)
