"""Check instance identity across scheduling, export and history."""

import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from gleaner.fetcher.config import Instance
from gleaner.fetcher.execution.runner import run_instance
from gleaner.fetcher.scheduling.history import History
from tests.fetcher.database import candidate_rows, frozen_requests, setup_database
from tests.fetcher.fixtures import archive, ranking, reply, search


class InstanceIdentityTest(unittest.TestCase):
    def setUp(self):
        self.db = setup_database(self)
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.history = History(self.root)

    def collect(self, instance_id, params, replies, due=100000, schedule="* * * * *"):
        template = instance_id.split("_")[0]
        instance = Instance(instance_id, template, True, schedule, params, "digest")
        config = {} if template == "evocalrank" else dict(
            workers=[dict(id="sample", url="https://worker.invalid")], max_attempts=1)
        with patch.dict("os.environ", GLEANER_CHECKER_URL="https://checker.invalid"):
            result = run_instance(self.root, instance, scheduled=due, config=config,
                                  transport=Mock(side_effect=replies), sleep=lambda _: None)
        manifest = self.history.show(result["run_id"])
        self.assertEqual(manifest["instance_id"], instance_id)
        for record in (result, manifest):
            self.assertNotIn("fetcher_id", record)
            self.assertNotIn("runner_id", record)
            self.assertNotIn("fetchers", record)
        for observation in manifest["windows"] + manifest["attempts"]:
            self.assertEqual(observation["instance_id"], instance_id)
            self.assertNotIn("fetcher_id", observation)
        return manifest

    def rows(self, run):
        rows = [item for body in frozen_requests(self.db, run["run_id"]) for item in body["items"]]
        observed = candidate_rows(run["run_id"], queued=True)
        self.assertCountEqual([(r["aid"], r["metadata"]["origins"]) for r in rows],
                              [(r["aid"], r["metadata"]["origins"]) for r in observed])
        for row in rows:
            meta = row["metadata"]
            self.assertNotIn("fetcher_id", meta)
            self.assertNotIn("runner_id", meta)
            self.assertNotIn("fetchers", meta)
            self.assertEqual(meta["instance_id"], run["instance_id"])
            self.assertEqual(meta["run_id"], run["run_id"])
            self.assertEqual(meta["template"], run["template"])
            self.assertTrue(meta["origins"])
        return rows

    def test_moving_between_tiers_retains_exports_and_history(self):
        first = self.collect("recent-uploader_5", dict(mid=5), [archive(1, 1, (7, 99999))])
        second = self.collect("recent-uploader_5", dict(mid="5", lookback_hours=48),
                              [archive(1, 2, (8, 199999), (7, 99999))], due=200000, schedule="0 0 * * *")
        self.assertEqual([r["windows"][0]["lookback_hours"] for r in (first, second)], [24, 48])
        self.assertEqual([row["aid"] for row in self.rows(first)], [7])
        self.assertEqual([row["aid"] for row in self.rows(second)], [8])
        self.assertCountEqual([row["aid"] for row in candidate_rows(second["run_id"])], [7, 8])
        history = self.history.history("recent-uploader_5", 99999, 200001)
        self.assertCountEqual([(r["instance_id"], r["run_id"]) for r in history],
                              [(r["instance_id"], r["run_id"]) for r in (first, second)])
        self.assertCountEqual([(r["instance_id"], r["run_id"], r["locally_queued"])
                               for r in self.history.trace(7)],
                              [("recent-uploader_5", first["run_id"], True),
                               ("recent-uploader_5", second["run_id"], False)])

    def test_same_aid_from_two_authors_keeps_both_identities(self):
        page = reply(dict(code=0, data=dict(page=dict(num=1, size=30, total=1),
                                          archives=[dict(aid=7, pubdate=99999, upMid=5)])))
        runs = [self.collect(f"recent-uploader_{mid}", dict(mid=mid), [page]) for mid in (5, 6)]
        self.assertNotEqual(runs[0]["run_id"], runs[1]["run_id"])
        self.assertTrue(all(run["status"] == "complete" for run in runs))
        rows = [row for run in runs for row in self.rows(run)]
        self.assertCountEqual([(r["aid"], r["metadata"]["instance_id"], r["metadata"]["mid"])
                               for r in rows], [(7, "recent-uploader_5", "5"), (7, "recent-uploader_6", "6")])
        for row in rows:
            meta = row["metadata"]
            origin, = meta["origins"]
            self.assertEqual((origin["mid"], origin["publisher_mid"]), (meta["mid"], "5"))
            self.assertNotIn("baseline", origin)
        self.assertCountEqual([hit["instance_id"] for hit in self.history.trace(7)],
                              ["recent-uploader_5", "recent-uploader_6"])
        again = [self.collect(f"recent-uploader_{mid}", dict(mid=mid), [page], due=100060)
                 for mid in (5, 6, 8)]
        self.assertEqual([row["metadata"]["mid"] for run in again for row in self.rows(run)], ["8"])

    def test_failure_and_request_counts_belong_to_each_author(self):
        failed = self.collect("recent-uploader_5", dict(mid=5), [(502, b"")])
        good = self.collect("recent-uploader_6", dict(mid=6), [archive(1, 1, (7, 99999))])
        self.assertEqual(self.rows(failed), [])
        self.assertEqual((failed["status"], failed["requests"], failed["failed_attempts"]), ("failed", 1, 1))
        self.assertTrue(failed["error"])
        self.assertEqual((good["status"], good["requests"], good["failed_attempts"]), ("complete", 1, 0))
        self.assertEqual((good["candidates"], good["locally_queued"], good["error"]), (1, 1, None))
        self.assertEqual([r["metadata"]["mid"] for r in self.rows(good)], ["6"])
        for item in (failed, good):
            row, = self.history.history(item["instance_id"], 99999, 100001)
            self.assertEqual(row["status"], item["status"])

    def test_keyword_and_ranking_keep_the_registered_instance_id(self):
        for name, params, response in [
            ("recent-keyword_example", dict(keyword="Example", lookback_hours=[1]), search(1, 1, (7, 99999))),
            ("evocalrank_example", dict(issues=[1]), reply(ranking(1))),
        ]:
            with self.subTest(name=name):
                run = self.collect(name, params, [response])
                rows = self.rows(run)
                self.assertTrue(rows)
                for row in rows:
                    self.assertEqual(row["metadata"]["instance_id"], name)
