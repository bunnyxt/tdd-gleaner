import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch
from urllib.parse import parse_qs, urlsplit

from gleaner.fetcher.execution.pages import Pages
from gleaner.fetcher.templates.recent_keyword import RecentKeyword
from tests.fetcher.database import setup_database
from tests.fetcher.listings import END, PARAMS, page, reserve_run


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

    def test_union_uses_a_single_end_and_keeps_each_origin(self):
        candidates, attempts, windows = self.sample([
            page((2, 60), (1, 86400)),
            page((2, 60), (4, 3600)),
            page((6, 1), (2, 60), (4, 3600)),
        ])
        self.assertEqual(list(candidates), ["2", "1", "4", "6"])
        self.assertEqual([o["request"] for o in candidates["2"]], [1, 2, 3])
        self.assertEqual([o["lookback_hours"] for o in candidates["2"]], [24, 12, 1])
        self.assertEqual([w["unique_count"] for w in windows], [2, 2, 3])
        self.assertEqual([w["added_count"] for w in windows], [2, 1, 1])
        self.assertEqual([w["more_pages"] for w in windows], [False, False, False])
        self.assertEqual([a["filtered"] for a in attempts], [0, 0, 0])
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

    def test_missing_page_count_still_traverses_all_reported_results(self):
        replies = []
        for i in range(1, 4):
            status, body = page((i, i), total=3, size=1, number=i)
            payload = json.loads(body)
            del payload["data"]["numPages"]
            replies.append((status, json.dumps(payload).encode()))
        hits, attempts, (window,) = self.sample(replies, lookback_hours=[1])
        self.assertEqual((window["status"], len(attempts), len(hits)), ("complete", 3, 3))
        self.assertFalse(window["more_pages"])

    def test_conflicting_page_counts_never_claim_coverage(self):
        for total, count, reason in [(4, 1, "truncated search"), (3, 2, "inconsistent search page count")]:
            status, body = page((1, 1), (2, 2), (3, 3), total=total)
            payload = json.loads(body)
            payload["data"]["numPages"] = count
            hits, _, (window,) = self.sample([(status, json.dumps(payload).encode())], lookback_hours=[1])
            self.assertEqual((window["status"], window["error"], len(hits)), ("partial", reason, 3))

    def test_wholly_out_of_window_page_is_not_an_empty_success(self):
        hits, attempts, windows = self.sample([
            page((2, 0), (1, 86401), (4, 86402)), page(), page((3, 30)),
        ], interval_seconds=300)
        self.assertEqual(set(hits), {"3"})
        self.assertEqual([w["status"] for w in windows], ["partial", "complete", "complete"])
        self.assertEqual(windows[0]["error"], "search window mismatch")
        self.assertEqual(attempts[0]["filtered"], 3)
        self.assertIsNone(windows[2]["added_count"])

    def test_each_lookback_pages_past_the_planned_interval_using_its_original_query(self):
        hits, attempts, windows = self.sample([
            page((1, 10), (2, 180), (3, 300), total=6),
            page((4, 300), (5, 301), (6, 302), number=2, total=6),
            page((1, 10), (4, 300), (7, 301), total=4),
            page((8, 1800), number=2, total=4),
        ], lookback_hours=[24, 1], interval_seconds=300)
        self.assertEqual(set(hits), set("12345678"))
        self.assertEqual([w["status"] for w in windows], ["complete", "complete"])
        self.assertEqual([w["added_count"] for w in windows], [6, 2])
        self.assertEqual([w["pages"] for w in windows], [2, 2])
        self.assertTrue(all(not w["more_pages"] and "pagination_cutoff" not in w for w in windows))
        self.assertEqual([(o["page"], o["request"], o["lookback_hours"]) for o in hits["4"]],
                         [(2, 2, 24), (1, 3, 1)])
        self.assertEqual([a["page"] for a in attempts], [1, 2, 1, 2])
        for call, hours, number in zip(self.transport.call_args_list, [24, 24, 1, 1], [1, 2, 1, 2]):
            query = parse_qs(urlsplit(call.args[0]).query)
            self.assertEqual(query["page"], [str(number)])
            self.assertEqual(query["pubtime_begin_s"], [str(END - hours * 3600)])
            self.assertEqual(query["pubtime_end_s"], [str(END - 1)])

    def test_same_fifty_page_guard_for_every_cadence_and_explicit_window(self):
        for total in (50, 51):
            replies = [page((i, i), number=i, size=1, total=total) for i in range(1, 51)]
            for options in ({}, {"interval_seconds": 1}, {"interval_seconds": 7200}, {"start": END - 3600}):
                with self.subTest(total=total, options=options):
                    hits, attempts, (window,) = self.sample(replies, lookback_hours=[1], **options)
                    self.assertEqual((len(hits), window["pages"], len(attempts)), (50, 50, 50))
                    self.assertEqual(window["more_pages"], total > 50)
                    self.assertNotIn("pagination_cutoff", window)
                    if total == 50:
                        self.assertEqual((window["status"], window["added_count"]), ("complete", 50))
                    else:
                        self.assertEqual((window["status"], window["error"]),
                                         ("partial", "search page limit reached"))
                        self.assertIsNone(window["added_count"])

    def test_pagination_drift_and_duplicates_do_not_discard_later_pages(self):
        replies = [page((1, 1), number=1, total=4, size=1),
                   page((1, 1), number=2, total=3, size=1),
                   page((2, 2), number=3, total=3, size=1)]
        for options in ({"interval_seconds": 1}, {"start": END - 3600}):
            hits, _, (window,) = self.sample(replies, lookback_hours=[1], **options)
            self.assertEqual((window["status"], list(hits), len(hits["1"])), ("partial", ["1", "2"], 2))
            self.assertIn("search pagination changed", window["error"])
            self.assertIn("duplicate search result", window["error"])

    def test_manual_window_distinguishes_first_and_later_request_failures(self):
        errors = [(503, b"unavailable")] * 4
        for initial, status, count in [([], "failed", None), ([page((1, 10), size=1, total=2)], "partial", 1)]:
            with self.subTest(status=status):
                hits, _, (window,) = self.sample(initial + errors, start=END - 3600)
                self.assertEqual((window["status"], window["unique_count"]), (status, count))
                self.assertEqual(window["error"], "http_503")
                self.assertEqual(list(hits), ["1"] if initial else [])

    def test_later_page_failure_preserves_first_page_and_other_windows(self):
        hits, _, windows = self.sample([
            page((1, 1), (2, 2), (3, 3), total=4),
            *[(503, b"unavailable")] * 4, page((4, 4)),
        ], lookback_hours=[24, 1], interval_seconds=600)
        self.assertEqual(set(hits), set("1234"))
        self.assertEqual([w["status"] for w in windows], ["partial", "complete"])
        self.assertEqual([w["pages"] for w in windows], [2, 1])
        self.assertEqual([w["attempts"] for w in windows], [5, 1])
        self.assertEqual(windows[0]["error"], "http_503")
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

    def test_explicit_window_keeps_hits_when_the_page_count_shrinks(self):
        hits, _, (window,) = self.sample([
            page((1, 1), (2, 2), size=2, total=6),
            page((3, 3), (4, 4), number=2, size=2, total=4),
        ], start=END - 3600)
        self.assertEqual(set(hits), set("1234"))
        self.assertEqual(window["status"], "partial")
        self.assertEqual(window["error"], "search pagination changed")

    def test_possible_source_cap_applies_to_every_window(self):
        response = page(*[(i, i) for i in range(1, 1001)], size=1000)
        for options in ({"interval_seconds": 60}, {"start": END - 3600}):
            hits, _, (window,) = self.sample([response], lookback_hours=[1], **options)
            self.assertEqual(len(hits), 1000)
            self.assertEqual(window["status"], "partial")
            self.assertIn("possible search cap", window["error"])

    def test_incomplete_windows_report_reasons_and_are_distinct_from_empty_success(self):
        candidates, attempts, windows = self.sample(
            [(412, b"unavailable")] * 4 + [page((11, 100), (False, 100)), page()],
        )
        self.assertEqual(list(candidates), ["11"])
        self.assertEqual([w["status"] for w in windows], ["failed", "partial", "complete"])
        self.assertEqual([w["unique_count"] for w in windows], [None, 1, 0])
        self.assertEqual([w["added_count"] for w in windows], [None, None, None])
        self.assertEqual(windows[0]["error"], "http_412")
        self.assertEqual(windows[1]["error"], "invalid item at 2")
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
        self.assertEqual([w["error"] for w in windows], ["deadline"] * 3)
        self.assertEqual([w["attempts"] for w in windows], [0] * 3)
        self.assertEqual([w["unique_count"] for w in windows], [None] * 3)
        self.transport.assert_not_called()

    def test_exports_are_instance_local_transactional_and_in_discovery_order(self):
        db = setup_database(self)
        instance = "recent-keyword_example"
        template = RecentKeyword(PARAMS)
        hits = {aid: [{"source": "keyword"}] for aid in ("9007199254740993", "2", "7")}

        def export(name, template):
            run_id = reserve_run(db, name, template.keyword)
            return run_id, template.export(db, name, run_id, hits)

        with db.transaction(force_rollback=True):
            self.assertEqual(export(instance, template)[1], hits)
        with db.transaction():
            first_run, new = export(instance, template)
            self.assertEqual(list(new), list(hits))
        self.assertEqual(export(instance, template)[1], {})
        self.assertEqual({row["first_run_id"].hex for row in db.execute("SELECT first_run_id FROM exported_aid")},
                         {first_run})
        other = RecentKeyword(dict(PARAMS, keyword="Another song"))
        self.assertEqual(export("recent-keyword_another", other)[1], hits)

    def test_rejects_invalid_parameters_before_sending_requests(self):
        for invalid in [
            None, {}, {"keyword": "Example"}, dict(PARAMS, keyword=" "),
            dict(PARAMS, keyword="\ufeffExample"), dict(PARAMS, keyword="Example\x00song"),
            dict(PARAMS, lookback_hours=1), dict(PARAMS, lookback_hours=[]),
            dict(PARAMS, lookback_hours=[1, 0]), dict(PARAMS, lookback_hours=[True]),
            dict(PARAMS, pages=True), dict(PARAMS, pages=0), dict(PARAMS, pages=2), dict(PARAMS, pages=51),
            dict(PARAMS, retries=3), dict(PARAMS, delay_seconds=1), dict(PARAMS, typo=True),
        ]:
            with self.subTest(params=invalid), self.assertRaises(ValueError):
                RecentKeyword(invalid)
