import json
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch
from urllib.parse import parse_qs, urlsplit

from gleaner.fetcher.pages import Pages
from gleaner.fetcher.recent_uploader import RecentUploader


END = 1700000000


def archive(*items, page=1, total=None):
    meta = dict(num=page, size=2, total=len(items) if total is None else total)
    return 200, json.dumps(dict(code=0, data=dict(page=meta, archives=items))).encode()


def post(aid, age=10):
    return dict(aid=aid, pubdate=END - age)


class RecentUploaderTest(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)

    def sample(self, mids, replies, max_attempts=4, deadline=None, **options):
        self.template = RecentUploader(dict(mids=mids, **options))
        with self.db:
            self.template.initialize(self.db)
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        directory = Path(temp.name)
        (directory / "raw").mkdir()
        self.transport = Mock(side_effect=replies)
        config = dict(workers=[{"id": "sample", "url": "https://worker.invalid"}],
                      user_agents=["Example/1"], max_attempts=max_attempts)
        pages = Pages(directory, config, transport=self.transport, sleep=Mock(), deadline=deadline)
        hits, windows = self.template.fetch(END, pages)
        return hits, pages.attempts, windows

    def export(self, hits, run_id):
        with self.db:
            new = self.template.select_new(self.db, hits)
            self.template.on_exported(self.db, run_id, new)
        return set(new)

    def test_baselines_are_per_author_and_empty_successes_count(self):
        mids = [10, "20", 30]
        hits, attempts, windows = self.sample(
            mids, [archive(post(1))] + [(412, b"unavailable")] * 4 + [archive()],
        )
        self.assertEqual([w["status"] for w in windows], ["complete", "failed", "complete"])
        self.assertEqual([w["baseline"] for w in windows], [True, None, True])
        self.assertEqual([w["unique_count"] for w in windows], [1, None, 0])
        self.assertEqual([a["target"]["mid"] for a in attempts], ["10"] + ["20"] * 4 + ["30"])
        self.assertEqual([w["attempts"] for w in windows], [1, 4, 1])
        self.assertTrue(hits["1"][0]["baseline"])
        self.assertEqual(self.export(hits, "run-a"), {"1"})

        hits, _, windows = self.sample(mids, [archive(post(1)), archive(post(2)), archive(post(3))])
        self.assertEqual([w["baseline"] for w in windows], [False, True, False])
        self.assertEqual(hits["2"][0]["mid"], "20")
        self.assertFalse(hits["3"][0]["baseline"])
        self.assertEqual(self.export(hits, "run-b"), {"2", "3"})
        baselines = dict(self.db.execute("SELECT mid, run_id FROM uploader_baselines"))
        self.assertEqual(baselines, {"10": "run-a", "20": "run-b", "30": "run-a"})

    def test_pinned_old_post_boundaries_sparse_page_and_retries(self):
        hits, attempts, windows = self.sample([1, 2], [
            archive(post(1, 9000), post(2, 10), total=6),
            TimeoutError(), archive(post(3, 3600), post(4, 0), page=2, total=6),
            archive(post(5, 9000), total=3), archive(post(6), page=2, total=3),
        ], lookback_hours=1)
        self.assertEqual(set(hits), {"2", "3", "6"})
        self.assertEqual([w["status"] for w in windows], ["partial", "complete"])
        self.assertEqual([w["attempts"] for w in windows], [3, 2])
        self.assertEqual([w["pages"] for w in windows], [2, 2])
        self.assertEqual(hits["3"][0]["request"], 3)
        self.assertEqual(hits["3"][0]["start"], END - 3600)
        self.assertEqual(hits["3"][0]["end"], END)
        self.assertTrue(attempts[3]["short_page"])
        self.assertEqual(attempts[2]["retry"], 1)
        for attempt, request in zip(attempts, self.transport.call_args_list):
            query = parse_qs(urlsplit(request.args[0]).query, keep_blank_values=True)
            self.assertEqual(query["mid"], [attempt["target"]["mid"]])
            self.assertEqual(query["pn"], [str(attempt["page"])])
            self.assertEqual(query["keywords"], [""])

    def test_unordered_old_page_does_not_establish_a_baseline(self):
        old = archive(post(1, 9000), post(2, 8000), total=3)
        _, _, windows = self.sample([1], [old], lookback_hours=1, pages=1)
        self.assertEqual(windows[0]["status"], "partial")
        self.assertIsNone(windows[0]["baseline"])
        hits, _, windows = self.sample([1], [old, archive(post(3), page=2, total=3)], lookback_hours=1)
        self.assertEqual(set(hits), {"3"})
        self.assertEqual(windows[0]["pages"], 2)
        self.assertTrue(windows[0]["baseline"])

    def test_retry_can_recover_one_author_without_repeating_earlier_authors(self):
        hits, attempts, windows = self.sample(
            [1, 2], [archive(post(1)), (412, b"unavailable"), archive(post(2))],
        )
        self.assertEqual([w["status"] for w in windows], ["complete", "complete"])
        self.assertEqual([a["attempt"] for a in attempts], [1, 1, 2])
        self.assertEqual(attempts[1]["call_id"], attempts[2]["call_id"])
        self.assertEqual(hits["2"][0]["request"], 3)
        self.assertTrue(hits["2"][0]["baseline"])

    def test_deadline_preserves_the_first_page_and_counts_only_sent_requests(self):
        with patch("gleaner.fetcher.pages.time.time", return_value=END - 1), \
                patch("gleaner.service._http.time.monotonic", return_value=10.0):
            hits, attempts, windows = self.sample(
                [1, 2], [archive(post(1), post(2), total=4)], deadline=END,
            )
        self.assertEqual(set(hits), {"1", "2"})
        self.assertEqual([a["sent"] for a in attempts], [True, False, False])
        self.assertEqual([w["status"] for w in windows], ["partial", "failed"])
        self.assertEqual([w["attempts"] for w in windows], [1, 0])
        self.assertEqual([w["pages"] for w in windows], [1, 0])
        self.assertEqual([w["baseline"] for w in windows], [None, None])
        self.transport.assert_called_once()

    def test_sparse_window_crossing_needs_confirmation_on_the_next_page(self):
        def sparse(page, *items):
            meta = dict(num=page, size=4, total=16)
            return 200, json.dumps(dict(code=0, data=dict(page=meta, archives=items))).encode()

        hits, attempts, windows = self.sample([1, 2, 3], [
            sparse(1, post(1), post(2, 3601)),
            sparse(2, post(3, 3700), post(4, 3800)),
            sparse(1, post(5), post(6, 4000)),
            sparse(2, post(7, 3700), post(8, 3800)),
            sparse(1, post(9), post(10, 4000)),
            sparse(2, post(11, 4500)),
        ], lookback_hours=1)
        self.assertEqual(set(hits), {"1", "5", "9"})
        self.assertEqual([w["status"] for w in windows], ["complete", "partial", "partial"])
        self.assertEqual([w["pages"] for w in windows], [2, 2, 2])
        self.assertEqual(len(attempts), 6)

    def test_partial_results_keep_origins_and_retry_baseline_next_run(self):
        hits, _, windows = self.sample([1, 2, 3], [
            archive(post(1), post(2), total=4), (504, b"timeout"),
            archive(post(2), {"aid": 3}), archive(post(4, 95000), post(5, 100000), total=8),
        ], max_attempts=1)
        self.assertEqual([w["status"] for w in windows], ["partial", "partial", "complete"])
        self.assertEqual([o["mid"] for o in hits["2"]], ["1", "2"])
        self.assertIsNone(hits["1"][0]["baseline"])
        self.assertEqual(self.export(hits, "run-a"), {"1", "2"})
        hits, _, windows = self.sample([1, 2], [archive(post(1), post(3)), archive()])
        self.assertEqual([w["baseline"] for w in windows], [True, True])
        self.assertEqual(self.export(hits, "run-b"), {"3"})

    def test_rollback_reverts_both_export_and_baseline(self):
        hits, _, _ = self.sample([1], [archive(post(10))])
        self.template.on_exported(self.db, "run-a", hits)
        self.db.rollback()
        hits, _, windows = self.sample([1], [archive(post(10))])
        self.assertTrue(windows[0]["baseline"])
        self.assertEqual(self.export(hits, "run-b"), {"10"})

    def test_explicit_owner_mismatch_is_not_attributed_to_the_requested_mid(self):
        hits, attempts, windows = self.sample(["50", 51], [
            archive(dict(post(1), owner={"mid": 50}), dict(post(2), mid=50, owner={"mid": 52})),
            archive(post(3)),
        ])
        self.assertEqual(set(hits), {"1", "3"})
        self.assertEqual(hits["1"][0]["publisher_mid"], "50")
        self.assertEqual(hits["3"][0]["mid"], "51")
        self.assertEqual(windows[0]["status"], "partial")
        self.assertTrue(attempts[0]["errors"])

    def test_full_sorted_page_crosses_window_and_service_timeout_retries(self):
        hits, attempts, windows = self.sample([10, 20], [
            (200, b'{"code": -504}'), archive(post(1), post(2, 3601), total=10),
            archive(post(3, 3600), post(4, 3600), total=3),
            archive(post(5, 3600), total=3, page=2),
        ], lookback_hours=1)
        self.assertEqual(set(hits), {"1", "3", "4", "5"})
        self.assertEqual([w["pages"] for w in windows], [1, 2])
        self.assertEqual([a["retry"] for a in attempts], [0, 1, 0, 0])

    def test_invalid_parameters(self):
        for old in ({"retries": 3}, {"delay_seconds": 3}):
            with self.subTest(old=old), self.assertRaisesRegex(ValueError, "service.*max_attempts"):
                RecentUploader(dict(mids=[1], **old))
        for mids in [None, [], "12", [1, "01"], [True], [1.1], [" 1"], ["-1"], [0]]:
            with self.subTest(mids=mids), self.assertRaises(ValueError):
                RecentUploader({"mids": mids})
        for options in [dict(lookback_hours=[24]), dict(pages=0), dict(retries=-1),
                        dict(delay_seconds=True), dict(keyword="Sample")]:
            with self.subTest(options=options), self.assertRaises(ValueError):
                RecentUploader(dict(mids=[1], **options))
