import json
import multiprocessing
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from gleaner.discover import LIMIT, recent_day, run
from gleaner.util import sha256_file


def response(data):
    return 200, json.dumps(data).encode()


def listing(page, items, total, search=False, size=2):
    rows = [dict(aid=aid, pubdate=date) for aid, date in items]
    if search:
        data = dict(page=page, pagesize=size, numResults=total,
                    numPages=(total + size - 1) // size, result=rows)
    else:
        data = dict(page=dict(num=page, size=size, total=total), archives=rows)
    return response(dict(code=0, data=data))


def issue(n, legacy=False):
    return dict(ranknum=n, version=1.0 if legacy else 1.2,
                pubdate=["example"] if legacy else "example",
                main_rank=[dict(avid="av9007199254740993", rank="A")],
                second_rank=[], pick_up=[], ed=[], op=[], thanks_list=[dict(avid="av2")],
                **{"Vocaloid_pick_up" if legacy else "oth_pickup": [dict(avid="av10")]})


UP = {"fetcher_id": "up", "uploaders": [{"mid": "99", "recent_count": 4}]}
KW = {"fetcher_id": "search-a", "keyword": "Example"}
KW_B = {"fetcher_id": "search-b", "keyword": "Another example"}
RANK = {"fetcher_id": "rank", "issues": [1]}
FIRST = listing(1, [(10, 105), (11, 100)], 3)
LAST = listing(2, [(12, 99)], 3)
EMPTY = listing(1, [], 0)


class DiscoveryTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.state = self.root / "up" / "state.json"
        self.pause = self.root / ".bilibili" / "pause"
        self.sleep = Mock()

    def fetch(self, config, replies, end=110, **kwargs):
        self.http = Mock(side_effect=replies)
        return run(config, self.root, 100, end, transport=self.http, sleep=self.sleep, **kwargs)

    def test_window_and_override_per_fetcher(self):
        config = dict(RANK, issues=[1, 2], user_agents=["one", "two"])
        d, m = self.fetch(config, [response(issue(1, True)), response(issue(2))])
        self.assertEqual((m["stop"], m["requests"], m["occurrences"], m["candidates"]),
                         ("complete", 2, 4, 2))
        rows = {row["aid"]: row for row in map(json.loads, (d / "candidates.jsonl").read_text().splitlines())}
        self.assertEqual(rows["9007199254740993"]["origins"][0]["rank"], "A")
        self.assertTrue(rows["10"]["force_include"])
        self.assertIsNone(rows["10"]["origins"][0]["rank"])
        self.assertEqual(len(rows["10"]["origins"]), 2)
        self.assertEqual((d / "normal.jsonl").read_text(), "")
        self.assertEqual(len((d / "force_include.jsonl").read_text().splitlines()), 2)
        self.assertEqual(m["attempts"][1]["headers"]["User-Agent"], "two")
        for line in (d / "CHECKSUMS.sha256").read_text().splitlines():
            digest, name = line.split("  ")
            self.assertEqual(sha256_file(d / name), digest)
        d, m = self.fetch(KW, [listing(1, [(10, 105)], 1, True)])
        self.assertEqual(m["fetcher_id"], "search-a")
        self.assertFalse(json.loads((d / "candidates.jsonl").read_text())["force_include"])
        row = json.loads((d / "normal.jsonl").read_text())
        self.assertEqual((row["aid"], row["metadata"]["fetcher_id"]), (10, "search-a"))

    def test_agents_are_independent_and_stop_on_limit(self):
        config = dict(UP, user_agents=["up-a", "up-b"])
        _, m = self.fetch(config, [FIRST, (412, b"limit")], ua_index=1)
        self.assertEqual(m["stop"], "rate_limit")
        self.assertEqual([r["headers"]["User-Agent"] for r in m["attempts"]], ["up-b", "up-a"])
        self.assertEqual(self.http.call_count, 2)
        for bad in [[], ["x" * 513], [" "]]:
            with self.assertRaises(ValueError):
                self.fetch(dict(config, user_agents=bad), [])
            self.http.assert_not_called()

    def test_rate_limit_and_recovery(self):
        for error in [(412, b""), (429, b""), response({"code": -352}),
                      response({"code": -412}), response({"code": 0, "data": {"v_voucher": "x"}}),
                      TimeoutError(), (200, b"<html>"), (200, b"x" * (LIMIT + 1))]:
            d, m = self.fetch(UP, [FIRST, error], incremental=True)
            self.assertEqual((m["failures"], m["requests"], m["candidates"]), (1, 2, 2))
            self.assertNotIn("through", self.state.read_text())
            self.assertTrue((d / "raw/1.bin").exists())
            self.assertFalse(self.pause.exists())
            state = json.loads(self.state.read_text())
            if m["stop"] == "rate_limit":
                self.assertNotIn("halt", state)
            else:
                with self.assertRaisesRegex(ValueError, "halted"):
                    self.fetch(UP, [], incremental=True)
                del state["halt"]
                self.state.write_text(json.dumps(state))
        _, m = self.fetch(UP, [FIRST, LAST], incremental=True)
        self.assertEqual(m["completed"], 1)
        self.assertIn('"through":110', self.state.read_text())

    def test_tiers_overlap_and_issue_once(self):
        self.fetch(RANK, [response(issue(1))], incremental=True)
        self.assertEqual(self.fetch(RANK, [], end=200, incremental=True)[1]["due"], 0)
        config = dict(UP, overlap_seconds=5,
                      uploaders=[dict(mid=i, recent_count=i) for i in (4, 1)] +
                                [dict(mid=9, recent_count=0)])
        self.fetch(config, [EMPTY, EMPTY, EMPTY], incremental=True)
        for days, replies in [(1, [EMPTY]), (7, [EMPTY, EMPTY]), (30, [EMPTY, EMPTY, EMPTY])]:
            _, m = self.fetch(config, replies,
                              end=110 + days * 86400, incremental=True)
            self.assertEqual(m["completed"], len(replies))
            self.assertEqual(m["attempts"][0]["start"], 105)
        self.assertEqual(self.fetch(config, [], end=110 + 30 * 86400, incremental=True)[1]["due"], 0)

    def test_budget_and_malformed(self):
        for options, reason in [({"pages": 1}, "page_budget"), ({"budget": 1}, "request_budget")]:
            _, m = self.fetch(UP, [FIRST], incremental=True, **options)
            self.assertEqual(m["stop"], reason)
            self.assertNotIn("through", self.state.read_text())
        for reply in [listing(2, [], 0), listing(1, [], 2), listing(1, [(True, 100)], 1)]:
            self.assertEqual(self.fetch(UP, [reply])[1]["failures"], 1)
        for data in [issue(2), dict(issue(1), extra=[]), dict(issue(1), main_rank=[{}]),
                     dict(issue(1), pubdate=[]), dict(issue(1), version=9)]:
            self.assertEqual(self.fetch(RANK, [response(data)])[1]["failures"], 1)

    def test_search_pages_and_boundaries(self):
        first = listing(1, [(10, 105), (11, 100)], 3, True)
        last = listing(2, [(11, 100)], 3, True)
        _, m = self.fetch(KW, [first, last])
        self.assertEqual((m["occurrences"], m["candidates"]), (3, 2))
        self.assertIn("pubtime_end_s=109", m["attempts"][1]["url"])
        _, m = self.fetch(KW, [listing(1, [(11, 110)], 1, True)])
        self.assertEqual((m["failures"], m["candidates"]), (1, 0))
        _, m = self.fetch(UP, [listing(1, [(11, 110), (12, 100)], 2)])
        self.assertEqual((m["failures"], m["candidates"]), (0, 1))

    def day(self, replies, config=KW, **options):
        self.http = Mock(side_effect=replies)
        return recent_day(config, self.root, transport=self.http, sleep=self.sleep, **options)

    def test_recent_day_filters_each_row_and_preserves_repeat_origins(self):
        # A whole page of old results must not hide eligible items on later pages.
        with patch("gleaner.discover.time.time", return_value=86500.8):
            d, m = self.day([
                listing(1, [(1, 98), (2, 99)], 6, True),
                listing(2, [(3, 100), (4, 86500)], 6, True),
                listing(3, [(3, 100), (5, 86499)], 6, True),
            ])
        self.assertEqual((m["stop"], m["start"], m["end"]), ("complete", 100, 86500))
        self.assertEqual((m["received"], m["before_start"], m["at_or_after_end"]), (6, 2, 1))
        self.assertEqual((m["duplicate_rows"], m["locally_queued"], m["submitted"]), (1, 2, 0))
        queued = list(map(json.loads, (d / "outbox.jsonl").read_text().splitlines()))
        self.assertEqual([r["aid"] for r in queued], [3, 5])
        self.assertEqual(len(queued[0]["metadata"]["origins"]), 2)
        self.assertIn("pubtime_end_s=86499", m["attempts"][0]["url"])

        hits = [listing(1, [(5, 86499), (6, 86500)], 2, True)]
        d, m = self.day(hits, end=86501)
        self.assertEqual((m["candidates"], m["previously_queued"], m["locally_queued"]), (2, 1, 1))
        self.assertEqual(json.loads((d / "outbox.jsonl").read_text())["aid"], 6)
        self.assertEqual(len((d / "candidates.jsonl").read_text().splitlines()), 2)
        self.assertEqual(self.day(hits, KW_B, end=86501)[1]["locally_queued"], 2)

    def test_latest_page_is_a_sample_with_same_queue_and_no_checkpoint(self):
        self.day([listing(1, [(1, 100)], 1, True)], end=86500)
        d, m = self.day([listing(1, [(1, 100), (2, 99), (3, 105)], 1000, True, size=3)],
                        end=86500, latest_page=True)
        self.assertEqual((m["requests"], m["search_scope"], m["stop"]), (1, "latest_page", "complete"))
        self.assertTrue(m["attempts"][0]["more_pages"])
        self.assertNotIn("pubtime", m["attempts"][0]["url"])
        self.assertEqual(json.loads((d / "outbox.jsonl").read_text())["aid"], 3)
        self.assertFalse((d.parent / "state.json").exists())
        with self.assertRaises(ValueError):
            self.day([], UP, end=86500)

    @patch.dict("os.environ", {"DISCOVERY_WORKER_URL":"https://worker.invalid", "DISCOVERY_WORKER_TOKEN":"a"*64})
    @patch("gleaner.discovery_worker.get")
    def test_two_endpoints_observe_the_same_window_independently(self, send):
        hit = listing(1, [(10, 101)], 1, True)
        send.side_effect = [(502,b"bad")] * 3 + [hit, hit]
        for arm, path in [("wbi","/search-wbi?"), ("legacy","/?")]:
            config = dict(KW, fetcher_id=arm, search_api=arm)
            directory, m = recent_day(config, self.root, end=86500, retries=3, budget=4, sleep=self.sleep)
            self.assertTrue(send.call_args.args[0].startswith("https://worker.invalid"+path))
            self.assertEqual(m["requests"], 4 if arm == "wbi" else 1)
            self.assertEqual(m["locally_queued"], 1)
            self.assertEqual("/wbi/" in m["attempts"][-1]["url"], arm == "wbi")
            self.assertEqual(json.loads((directory/"outbox.jsonl").read_text())["aid"], 10)
        with self.assertRaisesRegex(ValueError, "bound"):
            recent_day(dict(KW, fetcher_id="wbi"), self.root, end=86500, sleep=self.sleep)

    def test_transient_retries_preserve_page_identity_and_archive_every_attempt(self):
        config = dict(KW, user_agents=["ExampleA", "ExampleB"])
        d, m = self.day([TimeoutError(), (502, b"gateway error"), listing(1, [(1, 101)], 1, True)],
                        config, end=86500, budget=3)
        self.assertEqual((m["stop"], m["requests"], m["failed_attempts"], m["locally_queued"]),
                         ("complete", 3, 2, 1))
        attempts = m["attempts"]
        self.assertEqual([a["retry"] for a in attempts], [0, 1, 2])
        self.assertEqual(len({a["url"] for a in attempts}), 1)
        self.assertEqual({a["headers"]["User-Agent"] for a in attempts}, {"ExampleA"})
        self.assertEqual((d / "raw/2.bin").read_bytes(), b"gateway error")
        self.assertEqual(json.loads((d / "outbox.jsonl").read_text())["metadata"]["origins"][0]["request"], 3)
        self.assertEqual([call.args[0] for call in self.sleep.call_args_list], [3, 6, 9])

    def test_retries_respect_run_budget_and_access_responses(self):
        for status in (412, 429, 403):
            _, m = self.day([(status, b"response")], end=86500, retries=20)
            self.assertEqual(m["requests"], 1)
        _, m = self.day([(504, b"late")] * 2, end=86500, retries=20, budget=2)
        self.assertEqual((m["requests"], m["failed_attempts"], m["locally_queued"]), (2, 2, 0))

    @patch.dict("os.environ", {"DISCOVERY_WORKER_URL": "https://worker.invalid",
                               "DISCOVERY_WORKER_TOKEN": "a" * 64}, clear=True)
    @patch("gleaner.discovery_worker.build_opener")
    def test_real_transport_reports_wrapped_timeout_to_scheduler(self, build):
        import socket
        from io import BytesIO
        from urllib.error import URLError

        reply = BytesIO(listing(1, [], 0, True)[1])
        reply.code = 200
        build.return_value.open.side_effect = [URLError(socket.timeout()), reply]
        _, m = recent_day(KW, self.root, end=86500, budget=2, sleep=self.sleep)
        self.assertEqual((m["stop"], m["requests"], m["failed_attempts"]), ("complete", 2, 1))

    def test_partial_keyword_queue_and_integrity(self):
        d, m = self.day([listing(1, [(1, 101), (2, 102)], 3, True), (412, b"limit")],
                        end=86500)
        self.assertEqual((m["stop"], m["locally_queued"], m["submitted"]), ("rate_limit", 2, 0))
        for line in (d / "CHECKSUMS.sha256").read_text().splitlines():
            digest, name = line.split("  ")
            self.assertEqual(sha256_file(d / name), digest)
        (d / "outbox.jsonl").write_text("")
        with self.assertRaisesRegex(ValueError, "invalid outbox"):
            self.day([], end=86510)
        self.http.assert_not_called()

    def test_sparse_old_page_does_not_hide_a_later_upload(self):
        first = listing(1, [(11, 99)], 3)
        directory, result = self.fetch(UP, [first, listing(2, [(12, 105)], 3)], incremental=True)
        self.assertEqual((result["stop"], result["requests"]), ("complete", 2))
        self.assertEqual(json.loads((directory / "normal.jsonl").read_text())["aid"], 12)

    def test_sparse_final_archive_page_cannot_advance_checkpoint(self):
        _, result = self.fetch(UP, [listing(1, [(11, 105)], 2)], incremental=True)
        self.assertEqual((result["stop"], result["candidates"]), ("source_error", 1))
        self.assertNotIn("through", self.state.read_text())

    def test_sparse_archives_continue_and_keep_publisher(self):
        first = listing(1, [(11, 105)], 3)
        d, m = self.fetch(UP, [first, LAST])
        self.assertEqual(m["stop"], "complete")
        self.assertTrue(m["attempts"][0]["short_page"])
        self.assertEqual(m["requests"], 2)

    @patch.dict("os.environ", {"DISCOVERY_WORKER_TOKEN": "a" * 64})
    @patch("gleaner.discovery_worker.build_opener")
    def test_worker_get_and_no_fallback(self, build):
        from io import BytesIO
        from urllib.parse import parse_qs, urlsplit
        from urllib.error import HTTPError

        with self.assertRaisesRegex(ValueError, "worker"):
            run(KW, self.root, 100, 110)
        worker = {"id": "fixture", "url": "https://worker.invalid"}
        send = build.return_value.open
        search = dict(KW, keyword="Example + & Ω", fetcher_id="encoded")
        for config, reply in [(search, listing(1, [(10, 105)], 1, True)), (UP, EMPTY)]:
            body = BytesIO(reply[1])
            body.code = 200
            send.return_value = body
            config = dict(config, worker=worker, user_agents=["Example/1.0"])
            d, m = run(config, self.root, 100, 110, sleep=self.sleep)
            self.assertEqual(m["stop"], "complete")
            self.assertEqual(m["attempts"][0]["via"], "fixture")
            manifest = (d / "manifest.json").read_text()
            self.assertNotIn("worker.invalid", manifest)
            self.assertNotIn("a" * 64, manifest)
            req = send.call_args.args[0]
            self.assertEqual(req.get_method(), "GET")
            self.assertEqual(req.get_header("User-agent"), "Example/1.0")
            self.assertEqual(req.get_header("Authorization"), "Bearer " + "a" * 64)
            url = urlsplit(req.full_url)
            self.assertEqual((url.hostname, url.path), ("worker.invalid", "/"))
            self.assertEqual(url.query, urlsplit(m["attempts"][0]["url"]).query)
            query = parse_qs(url.query, keep_blank_values=True)
            if "keyword" in config:
                self.assertEqual(query["keyword"], [config["keyword"]])
            else:
                self.assertEqual(query["keywords"], [""])
        send.side_effect = OSError("worker.invalid")
        d, m = run(config, self.root, 100, 110, sleep=self.sleep)
        self.assertEqual(m["failures"], 1)
        self.assertNotIn("worker.invalid", (d / "manifest.json").read_text())
        send.side_effect = HTTPError(worker["url"], 412, "rejected", {}, BytesIO(b"limited"))
        d, m = run(config, self.root, 100, 110, sleep=self.sleep)
        self.assertEqual((m["stop"], send.call_count), ("rate_limit", 4))
        self.assertEqual((d / "raw/1.bin").read_bytes(), b"limited")
        self.assertFalse(self.pause.exists())

    @patch.dict("os.environ", {"DISCOVERY_WORKER_URL": "https://worker.invalid",
                               "DISCOVERY_WORKER_TOKEN": "a" * 64}, clear=True)
    @patch("gleaner.discovery_worker.get")
    def test_keyword_config_only_needs_its_source(self, send):
        send.return_value = listing(1, [], 0, True)
        _, result = run(KW, self.root, 100, 110, sleep=self.sleep)
        self.assertEqual(result["stop"], "complete")
        self.assertTrue(send.call_args.args[0].startswith("https://worker.invalid/?"))

    @patch.dict("os.environ", {}, clear=True)
    def test_worker_requires_secure_endpoint_and_token(self):
        from gleaner.discovery_worker import DiscoveryWorker

        for url in ["http://worker.invalid", "https://user@worker.invalid",
                    "https://worker.invalid/?token=value", "https://worker.invalid/path"]:
            with self.assertRaisesRegex(ValueError, "HTTPS"):
                DiscoveryWorker({"id": "fixture", "url": url})
        with self.assertRaisesRegex(ValueError, "TOKEN"):
            DiscoveryWorker({"id": "fixture", "url": "https://worker.invalid/"})

    def test_stop_before_next_target_and_keep_prior_checkpoint(self):
        config = dict(UP, uploaders=[dict(mid=i, recent_count=4) for i in (1, 2)])
        d, m = self.fetch(config, [listing(1, [(10, 105)], 1), (429, b"limit")],
                          incremental=True)
        self.assertEqual(m["stop"], "rate_limit")
        self.assertEqual((m["completed"], m["pending"], m["candidates"]), (1, 1, 1))
        self.assertNotIn("halt", json.loads(self.state.read_text()))
        self.assertEqual(self.state.read_text().count("through"), 1)

    def test_interrupt_archives_without_advancing(self):
        with self.assertRaises(KeyboardInterrupt):
            self.fetch(UP, [FIRST, KeyboardInterrupt()], incremental=True)
        self.assertFalse(self.state.exists())
        self.assertFalse(self.pause.exists())
        package = next(p for p in self.state.parent.iterdir() if p.is_dir())
        m = json.loads((package / "manifest.json").read_text())
        self.assertEqual((m["stop"], m["candidates"]), ("interrupted", 2))

    def test_rejects_mixed_configs_and_rebinding(self):
        self.fetch(KW, [listing(1, [], 0, True)])
        for invalid in [dict(KW, issues=[1]), dict(UP, keyword="Example"),
                        dict(KW, keyword=["A", "B"]), dict(KW, keywords=["B"]),
                        dict(UP, fetcher_id="../bad"), dict(KW, keyword="changed"),
                        dict(RANK, fetcher_id=KW["fetcher_id"])]:
            with self.assertRaises(ValueError):
                self.fetch(invalid, [])
            self.http.assert_not_called()

    def test_independent_schedules_budgets_and_errors(self):
        empty = listing(1, [], 0, True)
        first = listing(1, [(10, 105), (11, 100)], 3, True)
        a, m = self.fetch(KW, [first], incremental=True, budget=1)
        self.assertEqual(m["stop"], "request_budget")
        b, m = self.fetch(KW_B, [empty], incremental=True)
        self.assertEqual(m["completed"], 1)
        self.assertNotIn("through", (a.parent / "state.json").read_text())
        _, m = self.fetch(KW, [TimeoutError()], incremental=True)
        self.assertEqual(m["stop"], "source_error")
        _, m = self.fetch(dict(KW_B, overlap_seconds=2), [empty], end=113, incremental=True)
        self.assertEqual(m["attempts"][0]["start"], 108)
        self.assertEqual(self.sleep.call_count, 4)
        before = (b.parent / "state.json").read_bytes()
        self.fetch(KW_B, [empty], end=120)
        self.assertEqual((b.parent / "state.json").read_bytes(), before)
        (a.parent / "state.json").write_bytes(before)
        with self.assertRaisesRegex(ValueError, "another fetcher"):
            self.fetch(KW, [], incremental=True)

    def test_rejection_is_local_to_one_fetcher(self):
        ctx = multiprocessing.get_context("spawn")
        started, release = ctx.Event(), ctx.Event()
        child = ctx.Process(target=reject_keyword, args=(self.root, started, release))
        child.start()
        try:
            self.assertTrue(started.wait(10))
            with self.assertRaisesRegex(ValueError, "already running"):
                self.fetch(KW, [], incremental=True)
            # Even a different keyword on the same upstream can run independently.
            self.assertEqual(self.fetch(KW_B, [listing(1, [], 0, True)])[1]["completed"], 1)
            self.assertEqual(self.fetch(RANK, [response(issue(1))])[1]["completed"], 1)
        finally:
            release.set()
            child.join(10)
            if child.is_alive():
                child.terminate()
                child.join()
        self.assertEqual(child.exitcode, 0)
        for config, recurring in [(KW_B, True), (UP, False)]:
            reply = EMPTY if config == UP else listing(1, [], 0, True)
            _, m = self.fetch(config, [reply], incremental=recurring)
            self.assertEqual((m["stop"], m["requests"], m["completed"]), ("complete", 1, 1))
        self.assertEqual(self.fetch(RANK, [response(issue(1))])[1]["stop"], "complete")


def reject_keyword(root, started, release):
    def reject(url, headers):
        started.set()
        if not release.wait(15):
            raise RuntimeError("parent did not release request")
        return 412, b"limit"
    run(KW, root, 100, 110, transport=reject, sleep=lambda _: None)
