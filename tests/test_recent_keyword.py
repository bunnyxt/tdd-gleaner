import json
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch
from urllib.parse import parse_qs, urlsplit

from gleaner.fetcher.pages import Pages
from gleaner.fetcher.recent_keyword import RecentKeyword


END = 1700000000
PARAMS = {"keyword": "Example song", "lookback_hours": [24, 12, 1]}


def page(*rows, total=None):
    items = [dict(aid=aid, pubdate=END - age) for aid, age in rows]
    count = len(items) if total is None else total
    data = dict(page=1, pagesize=3, numResults=count, numPages=(count + 2) // 3, result=items)
    return 200, json.dumps(dict(code=0, data=data)).encode()


class RecentKeywordTest(unittest.TestCase):
    def sample(self, replies, deadline=None, **overrides):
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
        hits, windows = template.fetch(END, pages)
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

    def test_failed_partial_and_empty_windows_remain_distinct(self):
        candidates, attempts, windows = self.sample(
            [(412, b"unavailable")] * 4 + [page((11, 100), (False, 100)), page()],
        )
        self.assertEqual(list(candidates), ["11"])
        self.assertEqual([w["status"] for w in windows], ["failed", "partial", "complete"])
        self.assertEqual([w["unique_count"] for w in windows], [None, 1, 0])
        self.assertEqual([w["added_count"] for w in windows], [None, None, None])
        self.assertEqual(attempts[0]["status"], 412)
        self.assertEqual([w["attempts"] for w in windows], [4, 1, 1])
        self.assertEqual([a["attempt"] for a in attempts[:4]], [1, 2, 3, 4])
        self.assertEqual(len({a["call_id"] for a in attempts[:4]}), 1)
        self.assertEqual(candidates["11"][0]["request"], 5)
        self.assertEqual((self.directory / "raw/1.bin").read_bytes(), b"unavailable")

    @patch("gleaner.service._http.time.monotonic", return_value=10.0)
    def test_transient_retry_keeps_attempt_order_and_continues_other_windows(self, _clock):
        candidates, attempts, windows = self.sample(
            [TimeoutError(), (504, b"late"), page((42, 60)), (502, b"failed")] +
            [TimeoutError()] * 3 + [page((43, 60))],
        )
        self.assertEqual([w["status"] for w in windows], ["complete", "failed", "complete"])
        self.assertEqual([w["attempts"] for w in windows], [3, 4, 1])
        self.assertEqual([attempt["retry"] for attempt in attempts], [0, 1, 2, 0, 1, 2, 3, 0])
        self.assertEqual([candidates[k][0]["request"] for k in ("42", "43")], [3, 8])
        self.assertEqual([c.args[0] for c in self.sleep.call_args_list], [3, 6, 3, 3, 6, 9, 3])

    def test_legacy_request_policy_must_move_to_the_service(self):
        for old in ({"retries": 3}, {"delay_seconds": 3}):
            with self.subTest(old=old), self.assertRaisesRegex(ValueError, "service.*max_attempts"):
                RecentKeyword(dict(PARAMS, **old))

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
            dict(PARAMS, retries=-1), dict(PARAMS, delay_seconds=1), dict(PARAMS, typo=True),
        ]:
            with self.subTest(params=invalid), self.assertRaises(ValueError):
                RecentKeyword(invalid)
