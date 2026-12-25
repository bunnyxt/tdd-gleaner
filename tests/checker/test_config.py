import tempfile
import unittest

from gleaner.checker.config import ConfigError, load
from tests.checker.fixtures import HAVE_PSYCOPG, write_config


class ConfigTest(unittest.TestCase):
    def test_retry_delays_keep_model_and_explicit_worker_settings_linear(self):
        with tempfile.TemporaryDirectory() as tmp:
            cfg = load(write_config(tmp))
            self.assertEqual([cfg.retry_delay(i, fetch=False) for i in range(1, 6)], [60, 120, 180, 240, None])
            self.assertIsNone(cfg.retry_delay(9, fetch=True))  # a lease may have expired
            for workers, expected in (({"max_tries": 3}, [60, 120, None]),
                                      ({"retry_delay_seconds": 2}, [2, 4, 6, 8, None]),
                                      ({"max_tries": 2, "retry_delay_seconds": 0}, [0, None])):
                cfg = load(write_config(tmp, workers=workers))
                for fetch in (True, False):
                    self.assertEqual([cfg.retry_delay(i, fetch=fetch) for i in range(1, len(expected) + 1)], expected)

    def test_pool_budget_is_independent_of_worker_count(self):
        with tempfile.TemporaryDirectory() as tmp:
            cfg = load(write_config(tmp, workers={"threads": 80}))
            self.assertEqual((cfg.pool_max_size, cfg.pool_max_idle_seconds), (12, 10))
            db = {"pool_max_size": 6, "pool_max_idle_seconds": 2.5}
            cfg = load(write_config(tmp, database=db))
            self.assertEqual((cfg.pool_max_size, cfg.pool_max_idle_seconds), (6, 2.5))
            for bad in ({"pool_max_size": 3}, {"pool_max_size": True}, {"pool_max_size": 5.5},
                        {"pool_max_idle_seconds": 0}, {"pool_max_idle_seconds": float("inf")},
                        {"pool_max_idle_seconds": False}, {"pool_max": 10}):
                with self.assertRaises(ConfigError):
                    load(write_config(tmp, database=bad))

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
            checker = {"name": "jev-1.14.0/test", "model": "jev-1.14.0", "questions": "questions.json"}
            for bad in ({"max_attempts": 0}, {"max_attempts": True}, {"timeout_seconds": 0},
                        {"timeout_seconds": -1}, {"timeout_seconds": float("nan")}):
                with self.assertRaises(ConfigError):
                    load(write_config(tmp, checker=dict(checker, **bad)))
            for guards in ({"failure_window": 0}, {"failure_window": -1}, {"failure_window": True},
                           {"failure_window": 1.9}, {"max_failure_rate": -0.1}, {"max_failure_rate": 1.5},
                           {"max_failure_rate": True}):
                with self.assertRaises(ConfigError):
                    load(write_config(tmp, guards=guards))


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
