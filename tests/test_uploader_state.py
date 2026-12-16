"""Exercise ownership changes across process, version and publication boundaries."""

import json
import sqlite3
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from threading import Barrier
from unittest.mock import Mock, patch

from gleaner.fetcher.config import Runner
from gleaner.fetcher.execution.runner import run_instance
from gleaner.fetcher.scheduling.history import History
from tests.test_recent_uploader import END, archive, post


class UploaderStateTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.history = History(self.root)

    def sample(self, name, mid=5, transport=None):
        runner = Runner(name, "recent-uploader", True, "* * * * *", dict(mids=[mid]), "hash")
        return run_instance(self.root, runner, scheduled=END,
                            config={"workers": [{"id": "sample", "url": "https://example.invalid"}]},
                            transport=transport or Mock(return_value=archive(post(7))), sleep=lambda _: None)

    def test_concurrent_handoff_only_claims_one_export(self):
        waiting = Barrier(2, timeout=5)

        def send(*args):
            waiting.wait()
            return archive(post(7))

        with ThreadPoolExecutor(max_workers=2) as pool:
            runs = list(pool.map(lambda name: self.sample(name, transport=send), ["old", "new"]))
        self.assertCountEqual([r["locally_queued"] for r in runs], [0, 1])
        self.assertCountEqual([r["locally_queued"] for r in self.history.trace(7)], [True, False])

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
            self.assertEqual(self.sample("existing")["locally_queued"], 0)
            self.assertEqual(self.sample("added", 6)["locally_queued"], 1)
            self.assertEqual(db.execute("SELECT * FROM uploader_baselines").fetchall(), [("5", "first")])
            self.assertCountEqual(db.execute("SELECT mid, aid FROM uploader_exports"), [("5", "7"), ("6", "7")])

    def test_retired_runner_has_its_committed_files_recovered_by_next_group(self):
        with patch.object(Path, "rename", side_effect=OSError("interrupted")):
            with self.assertRaisesRegex(OSError, "interrupted"):
                self.sample("old")
        result = self.sample("new")
        self.assertEqual(result["locally_queued"], 0)
        self.assertCountEqual([(r["runner_id"], r["locally_queued"]) for r in self.history.trace(7)],
                              [("old", True), ("new", False)])

    def test_broken_pending_batch_survives_without_blocking_another_runner(self):
        with patch.object(Path, "rename", side_effect=OSError("interrupted")):
            with self.assertRaisesRegex(OSError, "interrupted"):
                self.sample("old")
        staging, = (self.root / "data" / "old" / "runs").glob("*/.*")
        path = staging / "manifest.json"
        saved = path.read_text()
        path.write_text("{")
        with self.assertLogs("gleaner.fetcher.execution.state", level="WARNING") as logs:
            result = self.sample("other", 6)
        self.assertIn("data/old/", logs.output[0])
        self.assertEqual(result["locally_queued"], 1)
        self.assertEqual([r["runner_id"] for r in self.history.trace(7)], ["other"])
        (staging.with_name(staging.name[1:]) / "manifest.json").write_text(saved)
        self.assertEqual(self.sample("next")["locally_queued"], 0)
        self.assertCountEqual([r["runner_id"] for r in self.history.trace(7)], ["old", "other", "next"])

    def test_interruption_keeps_raw_evidence_but_no_committed_claims(self):
        replies = [archive(post(7), post(8), total=3), KeyboardInterrupt()]
        with self.assertRaises(KeyboardInterrupt):
            self.sample("old", transport=Mock(side_effect=replies))
        staging, = (self.root / "data" / "old" / "runs").glob("*/.*")
        self.assertTrue((staging / "CHECKSUMS.sha256").is_file())
        self.assertEqual(self.sample("new")["locally_queued"], 1)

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
        unbound = self.sample("unbound")
        self.assertEqual(unbound["requests"], 0)
        self.assertIn("identity", unbound["error"])
        (old / "identity.json").write_text(json.dumps(dict(fetcher_id="retired", template="recent-uploader")))
        blocked = self.sample("new")
        self.assertEqual(blocked["status"], "failed")
        self.assertEqual(blocked["requests"], 0)
        path = old / "runs" / "2025-01-01" / "first" / "outbox.jsonl"
        path.parent.mkdir(parents=True)
        interrupted = path.parent.with_name(".abandoned")
        interrupted.mkdir()
        (interrupted / "outbox.jsonl").write_text("{")
        path.write_text(json.dumps(dict(aid=7, metadata=dict(origins=[dict(mid="5")]))))
        result = self.sample("new")
        self.assertEqual(result["locally_queued"], 0)
        self.assertEqual(self.sample("other", 6)["locally_queued"], 1)
        with closing(sqlite3.connect(old / "state.sqlite")) as db:
            self.assertEqual(db.execute("SELECT * FROM uploader_baselines").fetchall(), [("5", "first")])
        with closing(sqlite3.connect(self.root / "uploader-state.sqlite")) as db:
            self.assertIsNone(db.execute("SELECT 1 FROM sqlite_master WHERE name='uploader_baselines'").fetchone())
