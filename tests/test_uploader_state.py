"""Exercise ownership changes across process, version and publication boundaries."""

import json
import sqlite3
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from threading import Barrier, Event
from unittest.mock import Mock, patch

from gleaner.fetcher.config import Instance
from gleaner.fetcher.execution.runner import run_instance
from gleaner.fetcher.scheduling.history import History
from tests.test_recent_uploader import END, archive, post


class UploaderStateTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.history = History(self.root)

    def sample(self, mid=5, transport=None):
        instance = Instance(f"recent-uploader_{mid}", "recent-uploader", True, "* * * * *", dict(mid=mid), "hash")
        return run_instance(self.root, instance, scheduled=END,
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

    def test_existing_shared_database_retains_exports_without_updating_legacy_baselines(self):
        shared = self.root / "uploader-state.sqlite"
        with closing(sqlite3.connect(shared)) as db:
            db.executescript("""
                PRAGMA user_version=1;
                CREATE TABLE uploader_exports(mid TEXT, aid TEXT, run_id TEXT, PRIMARY KEY(mid, aid));
                CREATE TABLE uploader_baselines(mid TEXT PRIMARY KEY, run_id TEXT);
                INSERT INTO uploader_exports VALUES ('5', '7', 'first');
                INSERT INTO uploader_baselines VALUES ('5', 'first');
            """)
            self.assertEqual(self.sample()["locally_queued"], 0)
            self.assertEqual(self.sample(6)["locally_queued"], 1)
            self.assertEqual(db.execute("SELECT * FROM uploader_baselines").fetchall(), [("5", "first")])
            self.assertCountEqual(db.execute("SELECT mid, aid FROM uploader_exports"), [("5", "7"), ("6", "7")])

    def test_restarted_instance_recovers_committed_files_before_export(self):
        with patch.object(Path, "rename", side_effect=OSError("interrupted")):
            with self.assertRaisesRegex(OSError, "interrupted"):
                self.sample()
        result = self.sample()
        self.assertEqual(result["locally_queued"], 0)
        self.assertCountEqual([(r["instance_id"], r["locally_queued"]) for r in self.history.trace(7)],
                              [("recent-uploader_5", True), ("recent-uploader_5", False)])

    def test_independent_instance_publishes_staged_export_from_retired_group(self):
        relative = "data/retired/runs/2025-01-01/old"
        directory = self.root / relative
        staging = directory.with_name(".old")
        staging.mkdir(parents=True)
        totals = dict(status="complete", requests=1, failed_attempts=0, candidates=1, locally_queued=1)
        owner = "recent-uploader_5"
        manifest = dict(totals, runner_id="retired", run_id="old", template="recent-uploader",
                        scheduled_at=END - 60, started_at=END - 59, finished_at=END - 58,
                        fetchers=[dict(totals, fetcher_id=owner)])
        (staging / "manifest.json").write_text(json.dumps(manifest))
        meta = dict(runner_id="retired", run_id="old", fetcher_id=owner, origins=[dict(mid="5")])
        for name in ("candidates", "outbox"):
            (staging / f"{name}.jsonl").write_text(json.dumps(dict(aid=7, metadata=meta)) + "\n")
        with closing(sqlite3.connect(self.root / "uploader-state.sqlite")) as db, db:
            db.executescript("""
                PRAGMA user_version=1;
                CREATE TABLE pending_exports(directory TEXT PRIMARY KEY);
                CREATE TABLE uploader_exports(mid TEXT, aid TEXT, run_id TEXT, PRIMARY KEY(mid, aid));
                INSERT INTO uploader_exports VALUES ('5', '7', 'old');
            """)
            db.execute("INSERT INTO pending_exports VALUES (?)", (relative,))

        self.assertEqual(self.sample()["locally_queued"], 0)
        self.assertEqual(json.loads((directory / "manifest.json").read_text()), manifest)
        self.assertCountEqual([(r["instance_id"], r.get("runner_id"), r["locally_queued"])
                               for r in self.history.trace(7)], [(owner, "retired", True), (owner, None, False)])

    def test_broken_pending_batch_survives_without_blocking_another_instance(self):
        with patch.object(Path, "rename", side_effect=OSError("interrupted")):
            with self.assertRaisesRegex(OSError, "interrupted"):
                self.sample()
        staging, = (self.root / "data" / "recent-uploader_5" / "runs").glob("*/.*")
        path = staging / "manifest.json"
        saved = path.read_text()
        path.write_text("{")
        with self.assertLogs("gleaner.fetcher.execution.state", level="WARNING") as logs:
            result = self.sample(6)
        self.assertIn("data/recent-uploader_5/", logs.output[0])
        self.assertEqual(result["locally_queued"], 1)
        self.assertEqual([r["instance_id"] for r in self.history.trace(7)], ["recent-uploader_6"])
        (staging.with_name(staging.name[1:]) / "manifest.json").write_text(saved)
        self.assertEqual(self.sample()["locally_queued"], 0)
        self.assertCountEqual([r["instance_id"] for r in self.history.trace(7)],
                              ["recent-uploader_5", "recent-uploader_6", "recent-uploader_5"])

    def test_interruption_keeps_raw_evidence_but_no_committed_claims(self):
        replies = [archive(post(7), post(8), total=3), KeyboardInterrupt()]
        with self.assertRaises(KeyboardInterrupt):
            self.sample(transport=Mock(side_effect=replies))
        staging, = (self.root / "data" / "recent-uploader_5" / "runs").glob("*/.*")
        self.assertTrue((staging / "CHECKSUMS.sha256").is_file())
        self.assertEqual(self.sample()["locally_queued"], 1)

    def test_upgrade_imports_archived_owners_even_after_a_group_is_removed(self):
        old = self.root / "data" / "retired"
        old.mkdir(parents=True)
        with closing(sqlite3.connect(old / "state.sqlite")) as db:
            db.executescript("""
                CREATE TABLE pending_exports(directory TEXT PRIMARY KEY);
                CREATE TABLE recent_exports(aid TEXT PRIMARY KEY, run_id TEXT);
                CREATE TABLE uploader_baselines(mid TEXT PRIMARY KEY, run_id TEXT);
                INSERT INTO recent_exports VALUES ('7', 'first');
                INSERT INTO uploader_baselines VALUES ('5', 'first');
            """)
        # Missing ownership evidence must not silently reset the cache or complete the import.
        unbound = self.sample()
        self.assertEqual(unbound["requests"], 0)
        self.assertIn("identity", unbound["error"])
        (old / "identity.json").write_text(json.dumps(dict(fetcher_id="retired", template="recent-uploader")))
        blocked = self.sample()
        self.assertEqual(blocked["status"], "failed")
        self.assertEqual(blocked["requests"], 0)
        path = old / "runs" / "2025-01-01" / "first" / "outbox.jsonl"
        path.parent.mkdir(parents=True)
        interrupted = path.parent.with_name(".abandoned")
        interrupted.mkdir()
        (interrupted / "outbox.jsonl").write_text("{")
        path.write_text(json.dumps(dict(aid=7, metadata=dict(origins=[dict(mid="5")]))))
        result = self.sample()
        self.assertEqual(result["locally_queued"], 0)
        self.assertEqual(self.sample(6)["locally_queued"], 1)
        with closing(sqlite3.connect(old / "state.sqlite")) as db:
            self.assertEqual(db.execute("SELECT * FROM uploader_baselines").fetchall(), [("5", "first")])
        with closing(sqlite3.connect(self.root / "uploader-state.sqlite")) as db:
            self.assertIsNone(db.execute("SELECT 1 FROM sqlite_master WHERE name='uploader_baselines'").fetchone())
