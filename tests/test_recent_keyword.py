import json
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch
from urllib.parse import parse_qs, urlsplit

from gleaner.fetcher.execution.pages import Pages
from gleaner.fetcher.templates.recent_keyword import RecentKeyword


END = 1700000000
PARAMS = {"keyword": "Example song", "lookback_hours": [24, 12, 1]}


def page(*rows, total=None, number=1, size=3):
    items = [dict(aid=aid, pubdate=END - age) for aid, age in rows]
    count = len(items) if total is None else total
    data = dict(page=number, pagesize=size, numResults=count, numPages=(count + size - 1) // size, result=items)
    return 200, json.dumps(dict(code=0, data=data)).encode()


class RecentKeywordTest(unittest.TestCase):
    def sample(self, replies, deadline=None, *, interval_seconds=None, start=None, **overrides):
        template = RecentKeyword(dict(PARAMS, **overrides))
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.directory = Path(temp.name)
        (self.directory / "raw").mkdir()
        self.transport = Mock(side_effect=replies)
        self.sleep = Mock()
        config = dict(workers=[{"id": "sample", "url": "https://worker.invalid"}],
                      user_agents=["Example/1", "Example/2"], max_attempts=4, delay_seconds=3)
        pages = Pages(self.directory, config, transport=self.transport, sleep=self.sleep, deadline=deadline)
        hits, windows = template.fetch(END, pages, interval_seconds=interval_seconds, start=start)
        return hits, pages.attempts, windows

    def test_union_uses_a_single_cutoff_and_keeps_each_origin(self):
        candidates, attempts, windows = self.sample([
            page((1, 86400), (2, 60), (3, 0), total=4),
            page((2, 60), (4, 3600), (5, 43201)),
            page((2, 60), (4, 3600), (6, 1)),
        ])
        self.assertEqual(list(candidates), ["1", "2", "4", "6"])
        self.assertEqual([o["request"] for o in candidates["2"]], [1, 2, 3])
        self.assertEqual([o["lookback_hours"] for o in candidates["2"]], [24, 12, 1])
        self.assertEqual([w["unique_count"] for w in windows], [2, 2, 3])
        self.assertEqual([w["added_count"] for w in windows], [2, 1, 1])
        self.assertEqual([w["more_pages"] for w in windows], [True, False, False])
        self.assertEqual([a["filtered"] for a in attempts], [1, 1, 0])
        calls = self.transport.call_args_list
        self.assertEqual(len(calls), 3)
        for hours, request, origin in zip(PARAMS["lookback_hours"], calls, candidates["2"]):
            url = urlsplit(request.args[0])
            self.assertEqual(url.hostname, "worker.invalid")
            query = parse_qs(url.query)
            self.assertEqual(url.path, "/x/web-interface/wbi/search/type")
            self.assertEqual(query["keyword"], ["Example song"])
            self.assertEqual(query["page"], ["1"])
            self.assertEqual(query["pubtime_begin_s"], [str(END - hours * 3600)])
            self.assertEqual(query["pubtime_end_s"], [str(END - 1)])
            self.assertEqual((origin["start"], origin["end"]), (END - hours * 3600, END))

    def test_first_page_sample_does_not_require_a_page_count(self):
        status, body = page((1, 60), (2, 50), (3, 40), total=4)
        payload = json.loads(body)
        del payload["data"]["numPages"]
        hits, attempts, windows = self.sample([(status, json.dumps(payload).encode())], lookback_hours=[1])
        self.assertEqual(windows[0]["status"], "complete")
        self.assertTrue(windows[0]["more_pages"])
        self.assertEqual(attempts[0]["errors"], [])
        self.assertNotIn("latest_page", hits["1"][0])

    def test_wholly_out_of_window_page_is_not_an_empty_success(self):
        hits, attempts, windows = self.sample([
            page((1, 86401), (2, 0), (4, 86402), total=1000), page(), page((3, 30)),
        ], interval_seconds=300)
        self.assertEqual(set(hits), {"3"})
        self.assertEqual([w["status"] for w in windows], ["partial", "complete", "complete"])
        self.assertEqual(windows[0]["error"], "search window mismatch")
        self.assertEqual(attempts[0]["filtered"], 3)
        self.assertIsNone(windows[2]["added_count"])

    def test_each_lookback_pages_through_ties_using_its_original_query(self):
        hits, attempts, windows = self.sample([
            page((1, 10), (2, 180), (3, 300), total=8),
            page((4, 300), (5, 301), (6, 302), number=2, total=8),
            page((1, 10), (4, 300), (7, 301), total=4),
        ], lookback_hours=[24, 1], interval_seconds=300)
        self.assertEqual(set(hits), set("1234567"))
        self.assertEqual([w["status"] for w in windows], ["complete", "complete"])
        self.assertEqual([w["added_count"] for w in windows], [6, 1])
        self.assertEqual([w["pages"] for w in windows], [2, 1])
        self.assertTrue(all(w["more_pages"] and w["pagination_cutoff"] == END - 300 for w in windows))
        self.assertEqual([(o["page"], o["request"], o["lookback_hours"]) for o in hits["4"]],
                         [(2, 2, 24), (1, 3, 1)])
        self.assertEqual([a["page"] for a in attempts], [1, 2, 1])
        for call, hours, number in zip(self.transport.call_args_list, [24, 24, 1], [1, 2, 1]):
            query = parse_qs(urlsplit(call.args[0]).query)
            self.assertEqual(query["page"], [str(number)])
            self.assertEqual(query["pubtime_begin_s"], [str(END - hours * 3600)])
            self.assertEqual(query["pubtime_end_s"], [str(END - 1)])

    def test_rolling_limit_preserves_partial_results_and_can_be_overridden(self):
        replies = [page((1, 10), (2, 11), (3, 12), total=7),
                   page((4, 60), (5, 120), (6, 3600), number=2, total=7),
                   page((7, 3600), number=3, total=7)]
        hits, _, (window,) = self.sample(replies, lookback_hours=[1], interval_seconds=7200)
        self.assertEqual(set(hits), set("123456"))
        self.assertEqual(window["pagination_cutoff"], END - 3600)
        self.assertEqual((window["status"], window["error"]), ("partial", "search page limit reached"))
        self.assertIsNone(window["added_count"])
        hits, _, (window,) = self.sample(replies, lookback_hours=[1], interval_seconds=7200, pages=3)
        self.assertEqual((len(hits), window["status"], window["pages"]), (7, "complete", 3))
        self.assertFalse(window["more_pages"])

    def test_later_page_failure_preserves_first_page_and_other_windows(self):
        hits, _, windows = self.sample([
            page((1, 1), (2, 2), (3, 3), total=4),
            *[(503, b"unavailable")] * 4, page((4, 4)),
        ], lookback_hours=[24, 1], interval_seconds=600)
        self.assertEqual(set(hits), set("1234"))
        self.assertEqual([w["status"] for w in windows], ["partial", "complete"])
        self.assertEqual([w["pages"] for w in windows], [2, 1])
        self.assertEqual([w["attempts"] for w in windows], [5, 1])
        self.assertIsNone(windows[1]["added_count"])

    def test_unreliable_pagination_keeps_later_hits_without_claiming_coverage(self):
        first = page((1, 1), (2, 2), (3, 3), total=4)
        for replies, error in [
            ([first, page((4, 2), number=2, total=4)], "search results out of order"),
            ([page((1, 1), (2, 120), (3, 2), total=4), page((4, 130), number=2, total=4)],
             "search results out of order"),
            ([first, page((4, 5), (5, 6), number=2, total=5)], "search pagination changed"),
        ]:
            with self.subTest(error=error):
                hits, _, (window,) = self.sample(replies, lookback_hours=[1], interval_seconds=60)
                self.assertIn("4", hits)
                self.assertEqual((window["status"], window["error"]), ("partial", error))

    def test_explicit_window_uses_its_own_budget_and_ignores_the_planned_boundary(self):
        replies = [page((i, i * 10), number=i, total=11, size=1) for i in range(1, 12)]
        hits, _, (window,) = self.sample(replies, start=END - 3600, interval_seconds=10)
        self.assertEqual((len(hits), window["pages"]), (10, 10))
        self.assertEqual((window["status"], window["error"]), ("partial", "search page limit reached"))
        self.assertNotIn("pagination_cutoff", window)

    def test_explicit_window_keeps_hits_when_the_page_count_shrinks(self):
        hits, _, (window,) = self.sample([
            page((1, 1), (2, 2), size=2, total=6),
            page((3, 3), (4, 4), number=2, size=2, total=4),
        ], start=END - 3600)
        self.assertEqual(set(hits), set("1234"))
        self.assertEqual(window["status"], "partial")
        self.assertEqual(window["error"], "search pagination changed")

    def test_search_cap_warning_applies_to_backfill_only(self):
        response = page(*[(i, i) for i in range(1, 1001)], size=1000)
        _, _, (window,) = self.sample([response], lookback_hours=[1], interval_seconds=60)
        self.assertEqual(window["status"], "complete")
        _, attempts, (window,) = self.sample([response], start=END - 3600)
        self.assertEqual(window["status"], "partial")
        self.assertIn("possible search cap; split window", attempts[0]["errors"])

    def test_rejects_invalid_intervals_before_a_rolling_query(self):
        for interval in (0, -1, True, 0.5):
            with self.subTest(interval=interval), self.assertRaisesRegex(ValueError, "interval_seconds"):
                self.sample([], interval_seconds=interval)
            self.transport.assert_not_called()

    def test_failed_partial_and_empty_windows_remain_distinct(self):
        candidates, attempts, windows = self.sample(
            [(412, b"unavailable")] * 4 + [page((11, 100), (False, 100)), page()],
        )
        self.assertEqual(list(candidates), ["11"])
        self.assertEqual([w["status"] for w in windows], ["failed", "partial", "complete"])
        self.assertEqual([w["unique_count"] for w in windows], [None, 1, 0])
        self.assertEqual([w["added_count"] for w in windows], [None, None, None])
        self.assertEqual(attempts[0]["http_status"], 412)
        self.assertEqual([w["attempts"] for w in windows], [4, 1, 1])
        self.assertEqual([a["attempt"] for a in attempts[:4]], [1, 2, 3, 4])
        self.assertEqual(len({a["call_id"] for a in attempts[:4]}), 1)
        self.assertEqual(candidates["11"][0]["request"], 5)
        self.assertEqual((self.directory / "raw/1.bin").read_bytes(), b"unavailable")

    @patch("gleaner.service.base.time.monotonic", return_value=10.0)
    def test_transient_retry_keeps_attempt_order_and_continues_other_windows(self, _clock):
        candidates, attempts, windows = self.sample(
            [TimeoutError(), (504, b"late"), page((42, 60)), (502, b"failed")] +
            [TimeoutError()] * 3 + [page((43, 60))],
        )
        self.assertEqual([w["status"] for w in windows], ["complete", "failed", "complete"])
        self.assertEqual([w["attempts"] for w in windows], [3, 4, 1])
        self.assertEqual([attempt["attempt"] for attempt in attempts], [1, 2, 3, 1, 2, 3, 4, 1])
        self.assertEqual([candidates[k][0]["request"] for k in ("42", "43")], [3, 8])
        self.assertEqual([c.args[0] for c in self.sleep.call_args_list], [3, 6, 3, 3, 6, 9, 3])

    def test_expired_windows_are_missing_samples_without_requests(self):
        hits, attempts, windows = self.sample([], deadline=0)
        self.assertEqual(hits, {})
        self.assertEqual([a["sent"] for a in attempts], [False] * 3)
        self.assertEqual([w["status"] for w in windows], ["failed"] * 3)
        self.assertEqual([w["attempts"] for w in windows], [0] * 3)
        self.assertEqual([w["unique_count"] for w in windows], [None] * 3)
        self.transport.assert_not_called()

    def test_exports_are_local_transactional_and_bound_to_the_keyword(self):
        template = RecentKeyword(PARAMS)
        first = sqlite3.connect(":memory:")
        second = sqlite3.connect(":memory:")
        for db in (first, second):
            self.addCleanup(db.close)
            with db:
                template.initialize(db)
        hits = {"9007199254740993": [{"source": "keyword"}]}
        template.on_exported(first, "interrupted", hits)
        first.rollback()
        self.assertEqual(template.select_new(first, hits), hits)
        with first:
            template.on_exported(first, "first", hits)
            template.on_exported(first, "replay", hits)
            RecentKeyword(dict(PARAMS, lookback_hours=[1])).initialize(first)
        self.assertEqual(template.select_new(first, hits), {})
        self.assertEqual(template.select_new(second, hits), hits)
        self.assertEqual(first.execute("SELECT run_id FROM recent_exports").fetchone(), ("first",))
        with self.assertRaisesRegex(ValueError, "another keyword"):
            RecentKeyword(dict(PARAMS, keyword="Different")).initialize(first)

    def test_rejects_invalid_parameters_before_sending_requests(self):
        for invalid in [
            None, {}, {"keyword": "Example"}, dict(PARAMS, keyword=" "),
            dict(PARAMS, keyword="\ufeffExample"),
            dict(PARAMS, lookback_hours=1), dict(PARAMS, lookback_hours=[]),
            dict(PARAMS, lookback_hours=[1, 0]), dict(PARAMS, lookback_hours=[True]),
            dict(PARAMS, pages=True), dict(PARAMS, pages=0),
            dict(PARAMS, retries=3), dict(PARAMS, delay_seconds=1), dict(PARAMS, typo=True),
        ]:
            with self.subTest(params=invalid), self.assertRaises(ValueError):
                RecentKeyword(invalid)
