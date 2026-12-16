"""Check logical fetcher identity across scheduling, export and history."""

import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock

from gleaner.fetcher.config import Instance
from gleaner.fetcher.execution.runner import run_instance
from gleaner.fetcher.scheduling.history import History
from tests.test_evocalrank import ranking
from tests.test_fetcher_delivery import archive, reply, search


class FetcherIdentityTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.history = History(self.root)

    def collect(self, runner, params, replies, due=100000):
        template = runner.split("_")[0]
        instance = Instance(runner, template, True, "* * * * *", params, "digest")
        config = {} if template == "evocalrank" else dict(
            workers=[dict(id="sample", url="https://worker.invalid")], max_attempts=1)
        result = run_instance(self.root, instance, scheduled=due, config=config,
                              transport=Mock(side_effect=replies), sleep=lambda _: None)
        manifest = self.history.show(result["run_id"])
        self.assertEqual(manifest["runner_id"], runner)
        return manifest

    def rows(self, run, name="outbox"):
        path = self.root / run["directory"] / f"{name}.jsonl"
        rows = [json.loads(line) for line in path.read_text().splitlines()]
        for row in rows:
            meta = row["metadata"]
            self.assertEqual(meta["runner_id"], run["runner_id"])
            self.assertEqual(meta["run_id"], run["run_id"])
            self.assertEqual(meta["template"], run["template"])
            self.assertTrue(meta["origins"])
        return rows

    def test_moving_between_tiers_retains_exports_and_history(self):
        first = self.collect("recent-uploader_a-001", dict(mids=[5]), [archive(1, 1, (7, 99999))])
        second = self.collect("recent-uploader_b-002", dict(mids=["5"], lookback_hours=48),
                              [archive(1, 2, (8, 199999), (7, 99999))], due=200000)
        self.assertEqual([r["windows"][0]["lookback_hours"] for r in (first, second)], [24, 48])
        self.assertEqual([row["aid"] for row in self.rows(first)], [7])
        self.assertEqual([row["aid"] for row in self.rows(second)], [8])
        self.assertCountEqual([row["aid"] for row in self.rows(second, "candidates")], [7, 8])
        history = self.history.history("recent-uploader_5", 99999, 200001)
        self.assertCountEqual([(r["runner_id"], r["run_id"]) for r in history],
                              [(r["runner_id"], r["run_id"]) for r in (first, second)])
        self.assertCountEqual([(r["fetcher_id"], r["runner_id"], r["locally_queued"])
                               for r in self.history.trace(7)],
                              [("recent-uploader_5", first["runner_id"], True),
                               ("recent-uploader_5", second["runner_id"], False)])

    def test_same_aid_from_two_authors_keeps_both_identities(self):
        page = reply(dict(code=0, data=dict(page=dict(num=1, size=30, total=1),
                                          archives=[dict(aid=7, pubdate=99999, upMid=5)])))
        run = self.collect("recent-uploader_a-001", dict(mids=[5, 6]), [page] * 2)
        self.assertEqual(run["status"], "complete")
        for name in ("candidates", "outbox"):
            rows = self.rows(run, name)
            self.assertCountEqual([(r["aid"], r["metadata"]["fetcher_id"], r["metadata"]["mid"])
                                   for r in rows], [(7, "recent-uploader_5", "5"), (7, "recent-uploader_6", "6")])
            for row in rows:
                meta = row["metadata"]
                origin, = meta["origins"]
                self.assertEqual((origin["mid"], origin["publisher_mid"]), (meta["mid"], "5"))
                self.assertNotIn("baseline", origin)
        self.assertCountEqual([hit["fetcher_id"] for hit in self.history.trace(7)],
                              ["recent-uploader_5", "recent-uploader_6"])
        again = self.collect("recent-uploader_a-001", dict(mids=[5, 6, 8]), [page] * 3, due=100060)
        self.assertEqual([row["metadata"]["mid"] for row in self.rows(again)], ["8"])

    def test_failure_and_request_counts_belong_to_each_author(self):
        run = self.collect("recent-uploader_a-001", dict(mids=[5, 6]),
                           [(502, b""), archive(1, 1, (7, 99999))])
        self.assertEqual(run["status"], "partial")
        by_id = {item["fetcher_id"]: item for item in run["fetchers"]}
        failed, good = by_id["recent-uploader_5"], by_id["recent-uploader_6"]
        self.assertEqual((failed["status"], failed["requests"], failed["failed_attempts"]), ("failed", 1, 1))
        self.assertTrue(failed["error"])
        self.assertEqual((good["status"], good["requests"], good["failed_attempts"]), ("complete", 1, 0))
        self.assertEqual((good["candidates"], good["locally_queued"], good["error"]), (1, 1, None))
        self.assertEqual([r["metadata"]["mid"] for r in self.rows(run)], ["6"])
        for item in (failed, good):
            row, = self.history.history(item["fetcher_id"], 99999, 100001)
            self.assertEqual(row["status"], item["status"])

    def test_keyword_and_ranking_keep_the_runner_name_as_fetcher_id(self):
        for name, params, response in [
            ("recent-keyword_example", dict(keyword="Example", lookback_hours=[1]), search(1, 1, (7, 99999))),
            ("evocalrank_example", dict(issues=[1]), reply(ranking(1))),
        ]:
            with self.subTest(name=name):
                run = self.collect(name, params, [response])
                self.assertEqual([item["fetcher_id"] for item in run["fetchers"]], [name])
                rows = self.rows(run)
                self.assertTrue(rows)
                for row in rows:
                    self.assertEqual(row["metadata"]["fetcher_id"], name)
