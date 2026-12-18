"""Exercise per-uploader claims and concurrency in independent runs."""

import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier, Event
from unittest.mock import Mock

from gleaner.fetcher.config import Instance
from gleaner.fetcher.database import connect
from gleaner.fetcher.execution.runner import run_instance
from gleaner.fetcher.scheduling.history import History
from gleaner.fetcher.templates.recent_uploader import RecentUploader
from tests.fetcher.database import setup_database
from tests.fetcher.listings import END, archive, post, reserve_run


class UploaderStateTest(unittest.TestCase):
    def setUp(self):
        self.db = setup_database(self)
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.history = History(self.root)

    def sample(self, mid=5, transport=None):
        instance = Instance(f"recent-uploader_{mid}", "recent-uploader", True, "* * * * *", dict(mid=mid), "hash")
        return run_instance(self.root, instance, window=(END - 86400, END),
                            config={"workers": [{"id": "sample", "url": "https://example.invalid"}]},
                            transport=transport or Mock(return_value=archive(post(7))), sleep=lambda _: None)

    def test_concurrent_run_for_one_author_skips_without_claiming_an_export(self):
        started, release = Event(), Event()

        def send(*args):
            started.set()
            self.assertTrue(release.wait(5))
            return archive(post(7))

        with ThreadPoolExecutor(max_workers=1) as pool:
            active = pool.submit(self.sample, 5, send)
            try:
                self.assertTrue(started.wait(5))
                skipped = self.sample()
                self.assertEqual((skipped["status"], skipped["requests"]), ("skipped", 0))
            finally:
                release.set()
        self.assertEqual(active.result()["locally_queued"], 1)
        self.assertEqual(self.sample()["locally_queued"], 0)
        self.assertCountEqual([r["locally_queued"] for r in self.history.trace(7)], [True, False])

    def test_concurrent_runs_for_distinct_authors_can_export_the_same_video(self):
        waiting = Barrier(2, timeout=5)

        def send(*args):
            waiting.wait()
            return archive(post(7))

        with ThreadPoolExecutor(max_workers=2) as pool:
            runs = list(pool.map(lambda mid: self.sample(mid, transport=send), [5, 6]))
        self.assertEqual([r["locally_queued"] for r in runs], [1, 1])
        self.assertCountEqual([r["instance_id"] for r in self.history.trace(7)],
                              ["recent-uploader_5", "recent-uploader_6"])

    def test_concurrent_claims_only_export_once_even_without_the_instance_lock(self):
        instance = "recent-uploader_5"
        runs = [reserve_run(self.db, instance, "5") for _ in range(2)]
        waiting = Barrier(2, timeout=5)

        def export(run_id, aids):
            template = RecentUploader({"mid": 5})
            with connect() as db:
                waiting.wait()
                return template.export(db, instance, run_id, {aid: [] for aid in aids})

        with ThreadPoolExecutor(max_workers=2) as pool:
            left, right = pool.map(export, runs, [("9", "2"), ("2", "9")])
        self.assertCountEqual([len(left), len(right)], [0, 2])
        rows = self.db.execute("SELECT first_run_id FROM exported_aid")
        self.assertEqual({row["first_run_id"].hex for row in rows}, {runs[0] if left else runs[1]})

    def test_query_mid_owns_export_even_when_publisher_changes(self):
        def sample(mid, publisher):
            return self.sample(mid, Mock(return_value=archive(dict(post(7), upMid=publisher))))

        first = sample(5, 6)
        self.assertEqual(first["locally_queued"], 1)
        self.assertEqual(sample(5, 5)["locally_queued"], 0)
        other = sample(6, 6)
        self.assertEqual(other["locally_queued"], 1)
        rows = self.db.execute("SELECT instance_id, first_run_id FROM exported_aid WHERE aid = 7")
        self.assertEqual({r["instance_id"]: r["first_run_id"].hex for r in rows},
                         {"recent-uploader_5": first["run_id"], "recent-uploader_6": other["run_id"]})

    def test_interruption_does_not_claim_partial_exports(self):
        replies = [archive(post(7), post(8), total=3), KeyboardInterrupt()]
        with self.assertRaises(KeyboardInterrupt):
            self.sample(transport=Mock(side_effect=replies))
        self.assertEqual(self.history.trace(7), [])
        self.assertIsNone(self.db.execute("SELECT 1 FROM exported_aid").fetchone())
        self.assertEqual(self.sample()["locally_queued"], 1)
