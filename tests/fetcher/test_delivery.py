"""Exercise templates through the same service, publication and history paths."""

import json
import tempfile
import unittest
from importlib.util import find_spec
from pathlib import Path
from unittest.mock import Mock, patch
from urllib.parse import parse_qs, urlsplit

from gleaner.fetcher.cli import execute, parser
from gleaner.fetcher.config import Instance, load_registry
from gleaner.fetcher.execution.runner import run_instance
from gleaner.fetcher.scheduling.history import History
from tests.fetcher.database import candidate_rows, frozen_requests, setup_database
from tests.fetcher.fixtures import archive, ranking, reply, search


class DeliveryTest(unittest.TestCase):
    def setUp(self):
        self.db = setup_database(self)
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.config = dict(workers=[dict(id="sample", url="https://worker.invalid")], max_attempts=1)
        self.keyword = Instance("recent-keyword_example", "recent-keyword", True, "* * * * *",
                                dict(keyword="Example", lookback_hours=[24, 1]), "digest")
        self.uploader = Instance("recent-uploader_5", "recent-uploader", True, "* * * * *",
                                 dict(mid=5), "digest")

    def collect(self, instance, replies, **options):
        self.send = Mock(side_effect=replies)
        with patch.dict("os.environ", GLEANER_CHECKER_URL="https://checker.invalid"):
            return run_instance(self.root, instance, transport=self.send, sleep=lambda _: None,
                                config=self.config, **options)

    def rows(self, result, *, override=None):
        body, = frozen_requests(self.db, result["run_id"])
        self.assertEqual(body["override"], override)
        self.assertEqual(body["source"], result["instance_id"])
        self.assertEqual(body["metadata"], {"run_id": result["run_id"], "template": result["template"]})
        for row in body["items"]:
            self.assertEqual(set(row), {"aid", "metadata"})
        return body["items"]

    @unittest.skipUnless(find_spec("yaml") and find_spec("croniter"), "requires the fetcher extra")
    def test_registered_runs_apply_cadence_and_keep_dedup_across_invocations(self):
        folder = self.root / "bundle"
        folder.mkdir()
        (folder / "excluded_mids.txt").touch()
        (folder / "recent-keyword_group.yaml").write_text(json.dumps(
            dict(template="recent-keyword", schedule="*/10 * * * *",
                 params=dict(keywords={"example": "Example", "other": "Other"}, lookback_hours=[24, 1]))))
        (folder / "recent-uploader_group.yaml").write_text(json.dumps(
            dict(template="recent-uploader", params=dict(mids=[5, 6]), schedule=dict(interval="1d"))))
        runtime = self.root / "runtime"
        self.root = runtime / "fetcher"
        service = runtime / "config" / "bilibili.json"
        service.parent.mkdir(parents=True)
        service.write_text(json.dumps(dict(self.config, pace_seconds=0)))
        end = 1700000400
        replies = [search(1, 3, (1, end - 120), (2, end - 500)),
                   search(2, 3, (3, end - 600)), search(1, 1, (3, end - 600)),
                   archive(1, 1, (1, end - 36 * 3600))]
        cli = parser("tdd-gl")
        with patch("gleaner.fetcher.config.BUNDLED", folder), patch("time.time", return_value=end), \
                patch.dict("os.environ", GLEANER_BILIBILI_CONFIG=str(service)), \
                patch("gleaner.fetcher.execution.pages.send", side_effect=replies * 2):
            for first in (True, False):
                keyword = execute(self.root, cli.parse_args(["run", self.keyword.instance_id]))
                author = execute(self.root, cli.parse_args(["run", self.uploader.instance_id]))
                self.assertEqual(keyword["interval_seconds"], 600)
                self.assertEqual([w["pages"] for w in keyword["windows"]], [2, 1])
                self.assertEqual(keyword["locally_queued"], 3 if first else 0)
                self.assertEqual(author["instance_id"], "recent-uploader_5")
                self.assertEqual(author["interval_seconds"], 86400)
                self.assertEqual([w["mid"] for w in author["windows"]], ["5"])
                self.assertEqual(author["windows"][0]["start"], end - 48 * 3600)
                self.assertEqual(author["locally_queued"], 1 if first else 0)
                self.assertEqual([r["aid"] for r in candidate_rows(author["run_id"])], [1])
        self.assertEqual(list(service.parent.iterdir()), [service])
        self.assertFalse((self.root / "instances").exists())
        history = History(self.root)
        for sibling in ("recent-keyword_other", "recent-uploader_6"):
            self.assertEqual(history.history(sibling, 0, end + 1), [])
        self.assertEqual({r["instance_id"] for r in self.db.execute("SELECT instance_id FROM instance")},
                         {self.keyword.instance_id, self.uploader.instance_id})

    def test_explicit_keyword_window_paginates_with_exact_bounds_and_shared_dedup(self):
        replies = [search(1, 3, (1, 108), (2, 105)), search(2, 3, (1, 100))]
        result = self.collect(self.keyword, replies, window=(100, 109))
        self.assertEqual((result["status"], result["error"]), ("partial", "duplicate search result"))
        self.assertEqual(result["window"], {"start": 100, "end": 109})
        self.assertIsNone(result["scheduled_at"])
        self.assertEqual(len(result["windows"]), 1)
        self.assertEqual(self.send.call_count, 2)
        for number, call in enumerate(self.send.call_args_list, 1):
            url = urlsplit(call.args[0])
            self.assertEqual(url.path, "/x/web-interface/wbi/search/type")
            query = parse_qs(url.query)
            self.assertEqual(query["page"], [str(number)])
            self.assertEqual(query["pubtime_begin_s"], ["100"])
            self.assertEqual(query["pubtime_end_s"], ["108"])
        rows = self.rows(result)
        self.assertEqual([row["aid"] for row in rows], [1, 2])
        self.assertEqual([o["request"] for o in rows[0]["metadata"]["origins"]], [1, 2])
        recent = self.collect(self.keyword, [search(1, 1, (1, 99999))] * 2, scheduled=100000)
        self.assertEqual(recent["locally_queued"], 0)
        self.assertEqual(len(History(self.root).trace(1)), 2)

    def test_interrupted_window_preserves_evidence_without_consuming_ids(self):
        first = search(1, 3, (1, 108), (2, 105))
        with self.assertRaises(KeyboardInterrupt):
            self.collect(self.keyword, [first, KeyboardInterrupt()], window=(100, 109))
        history = History(self.root)
        row, = history.history(None, 0, 4000000000)
        self.assertEqual((row["status"], row["requests"]), ("failed", 1))
        log, = (self.root / "logs" / "fetcher").glob(f"*/{self.keyword.instance_id}/{row['run_id']}/raw/1.bin")
        self.assertEqual(log.read_bytes(), first[1])
        self.assertEqual(history.show(row["run_id"])["error"], "interrupted")
        self.assertEqual(history.trace(1), [])
        result = self.collect(self.keyword, [first, search(2, 3, (3, 101))], window=(100, 109))
        self.assertEqual(result["locally_queued"], 3)

    def test_bad_bounds_keep_valid_rows_and_mark_the_gap(self):
        result = self.collect(self.keyword, [search(1, 3, (2, 109), (1, 99)),
                                             search(2, 3, (3, 100))], window=(100, 109))
        self.assertEqual(result["status"], "partial")
        self.assertIn("search window mismatch", result["error"])
        self.assertIn("search results out of order", result["error"])
        self.assertEqual([row["aid"] for row in self.rows(result)], [3])

    def test_page_limit_preserves_deliveries_and_next_lookback(self):
        end = 100000
        replies = [search(i, 101, (2*i-1, end-2*i+1), (2*i, end-2*i)) for i in range(1, 51)]
        replies.append(search(1, 2, (1, end-1), (101, end-101)))
        result = self.collect(self.keyword, replies, scheduled=end, interval_seconds=1)
        self.assertEqual((result["status"], result["error"]), ("partial", "search page limit reached"))
        self.assertEqual([w["status"] for w in result["windows"]], ["partial", "complete"])
        self.assertEqual([r["aid"] for r in self.rows(result)], list(range(1, 102)))
        self.assertEqual(result["failed_attempts"], 0)

    def test_invalid_rows_do_not_block_later_backfill_pages(self):
        for instance, listing in ((self.keyword, search), (self.uploader, archive)):
            with self.subTest(template=instance.template):
                replies = [listing(1, 3, (None, 108), (1, 107)), listing(2, 3, (2, 104))]
                result = self.collect(instance, replies, window=(100, 109))
                self.assertEqual(result["status"], "partial")
                self.assertEqual(result["attempts"][0]["invalid_rows"], 1)
                self.assertEqual([row["aid"] for row in self.rows(result)], [1, 2])

    def test_explicit_uploader_window_and_rolling_sample_share_dedup(self):
        result = self.collect(self.uploader, [archive(1, 3, (1, 99)), archive(2, 3, (2, 100))],
                              window=(100, 109))
        self.assertEqual(result["status"], "complete")
        self.assertNotIn("interval_seconds", result)
        self.assertEqual(result["windows"][0]["start"], 100)
        self.assertEqual([row["aid"] for row in self.rows(result)], [2])
        recent = self.collect(self.uploader, [archive(1, 1, (2, 99999))], scheduled=100000)
        self.assertNotIn("baseline", recent["windows"][0])
        self.assertEqual(recent["locally_queued"], 0)

    def test_short_last_archive_page_exhausts_the_reported_positions(self):
        result = self.collect(self.uploader, [archive(1, 2, (2, 99999))], scheduled=100000)
        self.assertEqual(result["status"], "complete")
        self.assertNotIn("baseline", self.rows(result)[0]["metadata"]["origins"][0])
        self.assertEqual(result["windows"][0]["stop_reason"], "last_page")
        self.assertEqual(result["locally_queued"], 1)

    def test_larger_backfill_crosses_empty_pages_and_only_exports_new_hits(self):
        replies = [archive(1, 12, (1, 107)), archive(2, 12), archive(3, 12),
                   archive(4, 12), archive(5, 12, (2, 107)), archive(6, 12)]
        limited = Instance(self.uploader.instance_id, self.uploader.template, True, "* * * * *",
                           dict(self.uploader.params, pages=2), "digest")
        result = self.collect(limited, replies[:2], window=(100, 109))
        self.assertEqual(result["status"], "partial")
        self.assertEqual(result["failed_attempts"], 0)
        self.assertEqual([r["aid"] for r in self.rows(result)], [1])
        window, = result["windows"]
        self.assertEqual((window["stop_reason"], window["next_page"]), ("page_limit", 3))
        self.assertEqual(window["uncovered"], dict(start=100, end=108))
        larger = Instance(self.uploader.instance_id, self.uploader.template, True, "* * * * *",
                          dict(self.uploader.params, pages=6), "digest")
        result = self.collect(larger, replies, window=(100, 109))
        self.assertEqual(result["status"], "complete")
        self.assertEqual([r["aid"] for r in self.rows(result)], [2])
        window, = result["windows"]
        self.assertEqual((window["pages"], window["empty_pages"]), (6, 4))
        self.assertNotIn("uncovered", window)
        self.assertNotIn("next_page", window)

    def test_scheduled_ranking_uses_its_slot_and_retries_an_unavailable_issue(self):
        instance = Instance("evocalrank_example", "evocalrank", True, "0 * * * *",
                            {"discover_latest": True}, "digest")
        self.config = None
        slot = 1893888000
        result = self.collect(instance, [(404, b"unavailable"), reply(ranking(908))], scheduled=slot)
        self.assertEqual([urlsplit(c.args[0]).path for c in self.send.call_args_list],
                         ["/data/rank_data/909.json", "/data/rank_data/908.json"])
        self.assertEqual((result["status"], result["failed_attempts"]), ("partial", 1))
        self.assertEqual(result["windows"][0]["expected_issue"], 909)
        self.assertTrue(self.rows(result, override="force_include"))
        late = ranking(909, main_rank=[{"avid": "av42"}])
        retry = self.collect(instance, [reply(late)], scheduled=slot + 3600)
        self.assertEqual((retry["status"], retry["requests"]), ("complete", 1))
        row, = self.rows(retry, override="force_include")
        self.assertEqual((row["aid"], row["metadata"]["origins"][0]["issue"]), (42, 909))
        self.assertEqual(self.collect(instance, [], scheduled=slot + 7200)["requests"], 0)

    @unittest.skipUnless(find_spec("yaml") and find_spec("croniter"), "requires the fetcher extra")
    def test_only_rankings_force_inclusion_and_completed_issues_are_not_requested_again(self):
        folder = self.root / "bundle"
        folder.mkdir()
        name = "evocalrank_example"
        (folder / f"{name}.yaml").write_text(json.dumps(
            dict(template="evocalrank", params={"issues": [1, 2]}, schedule="0 * * * *")))
        instance = load_registry(folder)[name]
        self.config = None
        with patch.dict("os.environ", GLEANER_BILIBILI_CONFIG="unused"):
            result = self.collect(instance, [reply(ranking(1, legacy=True)), reply(ranking(2))])
            self.assertEqual(result["status"], "complete")
            self.assertEqual(result["requests"], 2)
            self.assertTrue(all(urlsplit(call.args[0]).hostname == "www.evocalrank.com"
                                for call in self.send.call_args_list))
            rows = self.rows(result, override="force_include")
            self.assertEqual({row["aid"] for row in rows}, {10, 9007199254740993})
            self.assertCountEqual(rows, candidate_rows(result["run_id"]))
            for row in rows:
                self.assertEqual([o["issue"] for o in row["metadata"]["origins"]], [1, 2])
            replay = self.collect(instance, [])
            self.assertEqual((replay["status"], replay["requests"], replay["locally_queued"]),
                             ("complete", 0, 0))
            self.send.assert_not_called()
