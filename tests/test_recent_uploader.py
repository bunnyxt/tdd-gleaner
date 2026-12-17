import json
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch
from urllib.parse import parse_qs, urlsplit

from gleaner.fetcher.execution.pages import Pages
from gleaner.fetcher.templates.recent_uploader import RecentUploader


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

    def sample(self, mid, replies, max_attempts=4, deadline=None, *, start=None, interval_seconds=None, **options):
        self.template = RecentUploader(dict(mid=mid, **options))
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
        hits, windows = self.template.fetch(END, pages, start=start, interval_seconds=interval_seconds)
        return hits, pages.attempts, windows

    def export(self, hits, run_id):
        with self.db:
            new = self.template.select_new(self.db, hits)
            self.template.on_exported(self.db, run_id, new)
        return set(new)

    def test_per_author_outcomes_and_export_state(self):
        for mid, replies, status, count in [
            (10, [archive(post(1))], "complete", 1),
            ("20", [(412, b"unavailable")] * 4, "failed", None),
            (30, [archive()], "complete", 0),
        ]:
            with self.subTest(mid=mid):
                hits, attempts, (window,) = self.sample(mid, replies)
                self.assertEqual((window["status"], window["unique_count"]), (status, count))
                self.assertEqual([a["target"]["mid"] for a in attempts], [str(mid)] * len(replies))
                self.assertEqual(window["attempts"], len(replies))
                self.assertNotIn("baseline", window)
                self.assertEqual(self.export(hits, f"run-{mid}"), {"1"} if count else set())

        for mid, aid in [(10, 1), (20, 2), (30, 3)]:
            hits, _, (window,) = self.sample(mid, [archive(post(aid))])
            self.assertEqual(window["unique_count"], 1)
            self.assertEqual(hits[str(aid)][0]["mid"], str(mid))
            self.assertNotIn("baseline", hits[str(aid)][0])
            self.assertEqual(self.export(hits, f"repeat-{mid}"), set() if mid == 10 else {str(aid)})
        self.assertEqual(self.db.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall(),
                         [("uploader_exports",)])

    def test_rolling_lookback_covers_two_planned_intervals_or_the_configured_minimum(self):
        for interval, duration in ((None, 3600), (600, 3600), (2700, 5400), (86400, 172800)):
            with self.subTest(interval=interval):
                hits, attempts, windows = self.sample(
                    5, [archive(post(1, duration), post(2, duration + 1))],
                    lookback_hours=1, interval_seconds=interval,
                )
                self.assertEqual(set(hits), {"1"})
                self.assertEqual(hits["1"][0]["start"], END - duration)
                for record in (attempts[0], windows[0]):
                    self.assertEqual((record["start"], record["end"]), (END - duration, END))
                    self.assertEqual(record["lookback_hours"], duration / 3600)
                    if duration % 3600 == 0:
                        self.assertIs(type(record["lookback_hours"]), int)

    def test_explicit_window_ignores_cadence_and_minimum_lookback(self):
        hits, attempts, windows = self.sample(
            5, [archive(post(1, 42), post(2, 43))], start=END - 42, interval_seconds=86400,
        )
        self.assertEqual(set(hits), {"1"})
        for record in (attempts[0], windows[0]):
            self.assertEqual(record["start"], END - 42)
            self.assertIsNone(record["lookback_hours"])

    def test_default_page_budget_limits_each_author_independently(self):
        hits, attempts, (window,) = self.sample(5, [
            archive(page=1, total=9), archive(page=2, total=9),
            archive(page=3, total=9), archive(post(1), page=4, total=9),
        ])
        self.assertEqual(set(hits), {"1"})
        self.assertEqual([a["page"] for a in attempts], [1, 2, 3, 4])
        self.assertEqual((window["status"], window["next_page"]), ("partial", 5))
        hits, attempts, (window,) = self.sample(6, [archive(post(2))])
        self.assertEqual(set(hits), {"2"})
        self.assertEqual([a["page"] for a in attempts], [1])
        self.assertEqual(window["status"], "complete")

    def test_pinned_old_post_boundaries_and_retries(self):
        hits, attempts, (window,) = self.sample(1, [
            archive(post(1, 9000), post(2, 10), total=6),
            TimeoutError(), archive(post(3, 3600), post(4, 0), page=2, total=6),
        ], lookback_hours=1, pages=2)
        self.assertEqual(set(hits), {"2", "3"})
        self.assertEqual((window["status"], window["attempts"], window["pages"]), ("partial", 3, 2))
        self.assertEqual(hits["3"][0]["request"], 3)
        self.assertEqual(hits["3"][0]["start"], END - 3600)
        self.assertEqual(hits["3"][0]["end"], END)
        self.assertEqual(attempts[2]["attempt"], 2)
        for attempt, request in zip(attempts, self.transport.call_args_list):
            query = parse_qs(urlsplit(request.args[0]).query, keep_blank_values=True)
            self.assertEqual(query["mid"], [attempt["target"]["mid"]])
            self.assertEqual(query["pn"], [str(attempt["page"])])
            self.assertEqual(query["keywords"], [""])

    def test_sparse_page_with_one_old_post_does_not_end_pagination(self):
        hits, attempts, (window,) = self.sample(2, [
            archive(post(5, 9000), total=3), archive(post(6), page=2, total=3),
        ], lookback_hours=1, pages=2)
        self.assertEqual(set(hits), {"6"})
        self.assertTrue(attempts[0]["short_page"])
        self.assertEqual((window["status"], window["attempts"], window["pages"]), ("complete", 2, 2))

    def test_unordered_old_page_does_not_establish_the_cutoff(self):
        old = archive(post(1, 9000), post(2, 8000), total=3)
        _, _, windows = self.sample(1, [old], lookback_hours=1, pages=1)
        self.assertEqual(windows[0]["status"], "partial")
        self.assertEqual(windows[0]["stop_reason"], "page_limit")
        hits, _, windows = self.sample(1, [old, archive(post(3), page=2, total=3)], lookback_hours=1)
        self.assertEqual(set(hits), {"3"})
        self.assertEqual(windows[0]["pages"], 2)
        self.assertEqual(windows[0]["status"], "complete")

    def test_early_cutoff_tracks_order_across_empty_pages_and_equal_timestamps(self):
        hits, _, windows = self.sample(1, [
            archive(post(1, 3600), total=7), archive(page=2, total=7),
            archive(post(2, 3599), post(3, 3700), page=3, total=7),
            archive(post(4, 3600), page=4, total=7),
        ], pages=4, lookback_hours=1)
        self.assertEqual(set(hits), {"1", "2", "4"})
        self.assertEqual(windows[0]["stop_reason"], "last_page")

    def test_sorted_sparse_old_page_can_establish_the_cutoff(self):
        meta = dict(num=1, size=4, total=12)
        payload = dict(page=meta, archives=[post(1), post(2, 3601), post(3, 3602)])
        hits, _, windows = self.sample(1, [(200, json.dumps(dict(code=0, data=payload)).encode())],
                                       pages=1, lookback_hours=1)
        self.assertEqual(set(hits), {"1"})
        self.assertEqual(windows[0]["stop_reason"], "cutoff")
        self.assertEqual(windows[0]["status"], "complete")

    def test_changed_pagination_keeps_hits_and_requires_a_fresh_read(self):
        for change in (dict(total=3), dict(size=3)):
            meta = dict(num=2, size=2, total=4)
            meta.update(change)
            payload = dict(page=meta, archives=[post(2)])
            hits, _, windows = self.sample(1, [
                archive(post(1), total=4), (200, json.dumps(dict(code=0, data=payload)).encode()),
            ], lookback_hours=1)
            self.assertEqual(set(hits), {"1", "2"})
            window, = windows
            self.assertEqual((window["status"], window["next_page"]), ("partial", 1))
            self.assertEqual(window["stop_reason"], "pagination_changed")
            self.assertEqual(window["uncovered"], dict(start=END - 3600, end=END))

    def test_excess_rows_remain_an_error(self):
        hits, attempts, windows = self.sample(1, [archive(post(1), post(2), total=1)])
        self.assertEqual(set(hits), {"1", "2"})
        self.assertEqual(attempts[0]["errors"], ["inconsistent page length"])
        self.assertEqual(windows[0]["status"], "partial")
        self.assertEqual(windows[0]["stop_reason"], "invalid_page")

    def test_retry_keeps_the_same_call_id(self):
        hits, attempts, (window,) = self.sample(2, [(412, b"unavailable"), archive(post(2))])
        self.assertEqual(window["status"], "complete")
        self.assertEqual([a["attempt"] for a in attempts], [1, 2])
        self.assertEqual(attempts[0]["call_id"], attempts[1]["call_id"])
        self.assertEqual(hits["2"][0]["request"], 2)

    def test_deadline_preserves_the_first_page_and_counts_only_sent_requests(self):
        with patch("gleaner.fetcher.execution.pages.time.time", return_value=END - 1), \
                patch("gleaner.service.base.time.monotonic", return_value=10.0):
            hits, attempts, (window,) = self.sample(1, [archive(post(1), post(2), total=4)], deadline=END)
            self.assertEqual(set(hits), {"1", "2"})
            self.assertEqual([a["sent"] for a in attempts], [True, False])
            self.assertEqual((window["status"], window["attempts"], window["pages"]), ("partial", 1, 1))
            self.assertEqual((window["next_page"], window["stop_reason"]), (2, "request_error"))
            self.transport.assert_called_once()

            hits, attempts, (window,) = self.sample(2, [], deadline=END - 1)
            self.assertEqual(hits, {})
            self.assertEqual([a["sent"] for a in attempts], [False])
            self.assertEqual((window["status"], window["attempts"], window["pages"]), ("failed", 0, 0))
            self.assertEqual((window["next_page"], window["stop_reason"]), (1, "request_error"))
            self.transport.assert_not_called()

    def test_sparse_window_crossing_needs_confirmation_on_the_next_page(self):
        def sparse(page, *items):
            meta = dict(num=page, size=4, total=16)
            return 200, json.dumps(dict(code=0, data=dict(page=meta, archives=items))).encode()

        for age, next_page, expected in [
            (3601, [post(3, 3700), post(4, 3800)], "complete"),
            (4000, [post(3, 3700), post(4, 3800)], "partial"),
            (4000, [post(3, 4500)], "partial"),
        ]:
            with self.subTest(age=age, next_page=next_page):
                hits, attempts, (window,) = self.sample(1, [
                    sparse(1, post(1), post(2, age)), sparse(2, *next_page),
                ], lookback_hours=1, pages=2)
                self.assertEqual(set(hits), {"1"})
                self.assertEqual((window["status"], window["pages"], len(attempts)), (expected, 2, 2))

    def test_partial_results_keep_origins_and_deduplicate_next_run(self):
        hits, _, (window,) = self.sample(1, [
            archive(post(1), post(2), total=4), (504, b"timeout"),
        ], max_attempts=1)
        self.assertEqual(window["status"], "partial")
        self.assertEqual(hits["2"][0]["mid"], "1")
        self.assertEqual(self.export(hits, "run-a"), {"1", "2"})

        hits, _, (window,) = self.sample(2, [archive(post(2), {"aid": 3})], max_attempts=1)
        self.assertEqual(window["status"], "partial")
        self.assertEqual(hits["2"][0]["mid"], "2")
        self.assertEqual(self.export(hits, "run-b"), {"2"})

        hits, _, (window,) = self.sample(3, [archive(post(4, 95000), post(5, 100000), total=8)])
        self.assertEqual(window["status"], "complete")
        self.assertEqual(hits, {})
        hits, _, (window,) = self.sample(1, [archive(post(1), post(3))])
        self.assertEqual(window["status"], "complete")
        self.assertEqual(self.export(hits, "run-c"), {"3"})

    def test_rollback_reverts_export(self):
        hits, _, _ = self.sample(1, [archive(post(10))])
        self.template.on_exported(self.db, "run-a", hits)
        self.db.rollback()
        hits, _, _ = self.sample(1, [archive(post(10))])
        self.assertEqual(self.export(hits, "run-b"), {"10"})

    def test_other_publishers_do_not_interrupt_pagination_or_window_checks(self):
        hits, attempts, windows = self.sample(50, [
            archive(dict(post(1), upMid="51", owner={"mid": 51}), post(2), total=5),
            archive(post(3), dict(post(4, 3601), upMid=52), page=2, total=5),
        ], lookback_hours=1)
        self.assertEqual(set(hits), {"1", "2", "3"})
        self.assertEqual((hits["1"][0]["mid"], hits["1"][0]["publisher_mid"]), ("50", "51"))
        self.assertEqual(attempts[1]["before_start"], 1)
        self.assertEqual(windows[0]["status"], "complete")

    def test_invalid_or_conflicting_publisher_ids_are_not_exported(self):
        for fields in (dict(upMid=0), dict(upMid=True), dict(upMid="invalid"), dict(upMid=" 51"),
                       dict(upMid=51, mid=50), dict(upMid=51, owner={"mid": 52})):
            with self.subTest(fields=fields):
                hits, attempts, windows = self.sample(50, [archive(post(1), dict(post(2), **fields))])
                self.assertEqual(set(hits), {"1"})
                self.assertEqual(attempts[0]["invalid_rows"], 1)
                self.assertEqual(windows[0]["status"], "partial")

    def test_explicit_owner_mismatch_is_not_attributed_to_the_requested_mid(self):
        hits, attempts, windows = self.sample("50", [
            archive(dict(post(1), owner={"mid": 50}), dict(post(2), mid=50, owner={"mid": 52})),
        ])
        self.assertEqual(set(hits), {"1"})
        self.assertEqual(hits["1"][0]["publisher_mid"], "50")
        self.assertEqual(windows[0]["status"], "partial")
        self.assertTrue(attempts[0]["errors"])

    def test_full_sorted_page_crosses_window_and_service_timeout_retries(self):
        hits, attempts, (window,) = self.sample(10, [
            (200, b'{"code": -504}'), archive(post(1), post(2, 3601), total=10),
        ], lookback_hours=1)
        self.assertEqual(set(hits), {"1"})
        self.assertEqual(window["pages"], 1)
        self.assertEqual([a["attempt"] for a in attempts], [1, 2])

        hits, attempts, (window,) = self.sample(20, [
            archive(post(3, 3600), post(4, 3600), total=3),
            archive(post(5, 3600), total=3, page=2),
        ], lookback_hours=1)
        self.assertEqual(set(hits), {"3", "4", "5"})
        self.assertEqual(window["pages"], 2)
        self.assertEqual([a["attempt"] for a in attempts], [1, 1])

    def test_invalid_parameters(self):
        for interval in (0, -1, True, 1.5, "60"):
            with self.subTest(interval=interval), self.assertRaisesRegex(ValueError, "interval_seconds"):
                self.sample(1, [], interval_seconds=interval)
            self.transport.assert_not_called()
        for mid in [None, [], [1], [1, "01"], True, 1.1, " 1", "-1", 0]:
            with self.subTest(mid=mid), self.assertRaises(ValueError):
                RecentUploader({"mid": mid})
        with self.assertRaises(ValueError):
            RecentUploader({"mids": [1]})
        for options in [dict(lookback_hours=[24]), dict(pages=0), dict(retries=-1),
                        dict(delay_seconds=True), dict(keyword="Sample")]:
            with self.subTest(options=options), self.assertRaises(ValueError):
                RecentUploader(dict(mid=1, **options))
