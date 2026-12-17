import json
import sqlite3
import tempfile
import unittest
from pathlib import Path

from gleaner.fetcher.scheduling.history import History


class HistoryTest(unittest.TestCase):
    def setUp(self):
        private = tempfile.TemporaryDirectory()
        self.addCleanup(private.cleanup)
        self.root = Path(private.name)
        self.history = History(self.root)

    def archive(self, instance_id, scheduled, run_id, hits, new, *, legacy=False):
        path = self.root / instance_id / run_id
        path.mkdir(parents=True)
        metadata = {"origins": []}
        if not legacy:
            metadata.update(instance_id=instance_id, run_id=run_id)
        for name, aids in (("candidates", hits), ("outbox", new)):
            with (path / f"{name}.jsonl").open("w") as stream:
                for aid in aids:
                    print(json.dumps({"aid": aid, "metadata": metadata}), file=stream)
        started = (scheduled if scheduled is not None else 400) + 1
        manifest = dict(instance_id=instance_id, run_id=run_id, started_at=started,
                        scheduled_at=scheduled, finished_at=started + 2, status="complete",
                        requests=2, failed_attempts=0, candidates=len(hits),
                        locally_queued=len(new), windows=[{"lookback_hours": 2}])
        if not legacy:
            manifest["template"] = "recent-uploader" if instance_id.startswith("recent-uploader_") else "recent-keyword"
        (path / "manifest.json").write_text(json.dumps(manifest))
        self.history.finish(manifest, path)
        return manifest, path

    def batch(self, runner, scheduled, run_id, observations):
        path = self.root / runner / run_id
        path.mkdir(parents=True)
        fetchers, hits, queued = [], [], []
        for owner, aids, new in observations:
            meta = dict(runner_id=runner, run_id=run_id, fetcher_id=owner)
            hits.extend(dict(aid=aid, metadata=meta) for aid in aids or [])
            queued.extend(dict(aid=aid, metadata=meta) for aid in new)
            fetchers.append(dict(fetcher_id=owner, status="failed" if aids is None else "complete",
                                 requests=2, failed_attempts=2 if aids is None else 0,
                                 candidates=None if aids is None else len(aids), locally_queued=len(new),
                                 error="unavailable" if aids is None else None))
        for name, rows in (("candidates", hits), ("outbox", queued)):
            (path / f"{name}.jsonl").write_text("".join(json.dumps(row) + "\n" for row in rows))
        failures = sum(f["failed_attempts"] for f in fetchers)
        started = (scheduled or 400) + 1
        manifest = dict(runner_id=runner, run_id=run_id, started_at=started, scheduled_at=scheduled,
                        finished_at=started + 2, status="partial" if failures else "complete",
                        requests=2 * len(fetchers), failed_attempts=failures, candidates=len(hits),
                        locally_queued=len(queued), fetchers=fetchers)
        (path / "manifest.json").write_text(json.dumps(manifest))
        self.history.finish(manifest, path)
        return manifest, path

    def test_instance_history_follows_an_uploader_across_legacy_groups(self):
        first, second = "recent-uploader_101", "recent-uploader_102"
        alpha, beta = "recent-uploader_a-001", "recent-uploader_b-002"
        self.history.start(alpha, "one", 101, 100)
        manifest, path = self.batch(alpha, 100, "one", [(first, [41], [41]), (second, [41, 42], [])])
        self.history.finish(manifest, path)
        self.batch(beta, 200, "two", [(first, None, []), (second, [43], [43])])
        self.batch(beta, None, "three", [(first, [41, 44], [44])])
        with self.history._connect() as db:
            for table in ("slots", "schedules", "runs", "fetcher_runs", "fetcher_hits"):
                db.execute(f"ALTER TABLE {table} RENAME COLUMN instance_id TO fetcher_id")
        history = History(self.root)
        with history._connect() as db:
            self.assertEqual(db.execute("PRAGMA foreign_key_check").fetchall(), [])
            self.assertEqual(db.execute("PRAGMA integrity_check").fetchone()[0], "ok")
        history.finish(manifest, path)
        rows = history.history(first, 0, 500)
        self.assertEqual([r["runner_id"] for r in rows], [beta, beta, alpha])
        self.assertEqual([r["instance_id"] for r in rows], [first] * 3)
        self.assertEqual([r["candidates"] for r in rows], [2, None, 1])
        self.assertEqual((rows[1]["status"], rows[1]["error"]), ("failed", "unavailable"))
        self.assertEqual(rows[0]["trigger"], "manual")
        summary = history.status(first, 0, 500)
        self.assertEqual(summary["instances"][first]["unique_aids"], 2)
        self.assertEqual(summary["totals"]["candidates"], 3)
        self.assertEqual(summary["totals"]["requests"], 6)
        self.assertEqual(summary["totals"]["failed_attempts"], 2)
        self.assertEqual(summary["totals"]["manual"], 1)
        self.assertEqual(history.status(first, 200, 400)["totals"]["unique_aids"], 0)
        self.assertEqual(history.status(alpha, 0, 500)["totals"]["unique_aids"], 2)
        self.assertEqual(history.history(beta, 200, 300)[0]["status"], "partial")
        self.assertEqual(history.status(None, 0, 500)["totals"]["unique_aids"], 4)
        self.assertEqual(history.show("one")["instance_id"], alpha)
        self.assertEqual([item["instance_id"] for item in history.show("one")["fetchers"]], [first, second])
        self.assertEqual(json.loads((path / "manifest.json").read_text()), manifest)
        trace = history.trace(41)
        self.assertEqual([(r["instance_id"], r["runner_id"], r["run_id"], r["locally_queued"]) for r in trace],
                         [(first, alpha, "one", True), (second, alpha, "one", False),
                          (first, beta, "three", False)])

    def test_empty_runner_and_legacy_hits_remain_visible(self):
        self.archive("legacy", 100, "one", [41], [41], legacy=True)
        self.batch("empty", 200, "two", [])
        history = History(self.root)
        self.assertEqual(history.history("empty", 0, 300)[0]["instance_id"], "empty")
        self.assertEqual(history.status("empty", 0, 300)["instances"]["empty"]["complete"], 1)
        self.assertEqual(history.show("two")["fetchers"], [])
        self.assertEqual(history.show("two")["runner_id"], "empty")
        self.assertEqual(history.show("one")["instance_id"], "legacy")
        hit, = history.trace(41)
        self.assertEqual((hit["instance_id"], hit["locally_queued"]), ("legacy", True))

    def test_independent_source_uses_only_one_run_and_hit_index(self):
        name = "recent-uploader_101"
        self.history.start(name, "run", 101, 100)
        self.assertNotIn("runner_id", self.history.show("run"))
        manifest, path = self.archive(name, 100, "run", [41, 42], [41])
        self.history.finish(manifest, path)
        with self.history._connect() as db:
            tables = {r["name"] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            self.assertEqual(tables, {"slots", "schedules", "runs", "hits", "deliveries", "delivery_target"})
            self.assertEqual(db.execute("SELECT count(*) FROM hits").fetchone()[0], 2)
        row, = self.history.history(name, 0, 300)
        hit, = self.history.trace(41)
        for result in (row, hit, self.history.show("run")):
            self.assertNotIn("runner_id", result)
            self.assertNotIn("fetcher_id", result)
            self.assertEqual((result["instance_id"], result["run_id"]), (name, "run"))
        with self.assertRaisesRegex(ValueError, "identity"):
            self.history.finish(dict(manifest, fetchers=[]), path)
        for meta in ({"instance_id": name, "run_id": "different"}, {"run_id": "run"},
                     {"instance_id": name, "run_id": "run", "runner_id": name}):
            (path / "outbox.jsonl").write_text(json.dumps(dict(aid=41, metadata=meta)))
            with self.assertRaisesRegex(ValueError, "identity"):
                self.history.finish(manifest, path)
        self.assertTrue(self.history.trace(41)[0]["locally_queued"])

    def test_legacy_reservation_and_single_instance_replay_preserve_original_files(self):
        name = "recent-uploader_101"
        with self.history._connect() as db:
            for table in ("slots", "schedules", "runs"):
                db.execute(f"ALTER TABLE {table} RENAME COLUMN instance_id TO fetcher_id")
            db.execute("INSERT INTO schedules VALUES (?, '*/5 * * * *', 'UTC', NULL)", (name,))
            db.execute("INSERT INTO slots VALUES (?, 100, NULL)", (name,))
            db.execute("""INSERT INTO runs(fetcher_id, run_id, scheduled_at, started_at)
                          VALUES (?, 'old', 100, 101)""", (name,))
        history = History(self.root)
        schedule, = history.previous_schedules()
        reserved, = history.unfinished()
        self.assertEqual(schedule["last_slot"], 100)
        for row in (schedule, reserved, history.show("old")):
            self.assertEqual(row["instance_id"], name)
            self.assertNotIn("fetcher_id", row.keys())
        path = self.root / name / "old"
        path.mkdir(parents=True)
        owner = dict(fetcher_id=name, run_id="old")
        manifest = dict(owner, template="recent-uploader", scheduled_at=100, started_at=101,
                        finished_at=102, status="complete", requests=1, failed_attempts=0,
                        candidates=1, locally_queued=1, attempts=[owner], windows=[owner])
        line = json.dumps(dict(aid=41, metadata=owner)) + "\n"
        files = {"manifest.json": json.dumps(manifest), "candidates.jsonl": line, "outbox.jsonl": line}
        for filename, contents in files.items():
            (path / filename).write_text(contents)
        history.finish(manifest, path)
        history.finish(manifest, path)
        self.assertEqual(history.unfinished(), [])
        detail = history.show("old")
        row, = history.history(instance_id=name, since=0, now=200)
        hit, = history.trace(41)
        for result in (detail, detail["attempts"][0], detail["windows"][0], row, hit):
            self.assertEqual(result["instance_id"], name)
            self.assertNotIn("fetcher_id", result)
        self.assertEqual(history.status(instance_id=name, since=0, now=200)["totals"]["complete"], 1)
        self.assertEqual({file: (path / file).read_text() for file in files}, files)
        with self.assertRaisesRegex(ValueError, "identity"):
            history.finish(dict(manifest, instance_id="other"), path)

    def test_uploader_history_combines_old_membership_with_independent_slots(self):
        name = "recent-uploader_101"
        self.batch("group", 100, "old", [(name, [41], [41]), ("recent-uploader_102", [42], [42])])
        self.history.plan([(name, 300), (name, 490), (name, 600)],
                          missed=[(name, 200)], skipped=[(name, 400, "previous_running")])
        self.archive(name, 300, "new", [41, 43], [43])
        self.archive(name, None, "manual", [44], [44])
        history = History(self.root)
        rows = history.history(name, 0, 500)
        self.assertEqual([r["status"] for r in rows],
                         ["pending", "complete", "skipped", "complete", "missing", "complete"])
        self.assertEqual([r.get("runner_id") for r in rows if "runner_id" in r], ["group"])
        self.assertEqual(rows[1]["trigger"], "manual")
        self.assertEqual(rows[2]["skip_reason"], "previous_running")
        instance = history.status(name, 0, 500)["instances"][name]
        self.assertEqual((instance["planned"], instance["manual"], instance["next_scheduled_at"]), (5, 1, 600))
        self.assertEqual((instance["candidates"], instance["unique_aids"], instance["locally_queued"]), (4, 3, 3))
        totals = history.status(None, 0, 500)["totals"]
        self.assertEqual((totals["complete"], totals["unique_aids"], totals["candidates"]), (3, 4, 5))
        old, current = history.trace(41)
        self.assertEqual((old["runner_id"], old["instance_id"], old["locally_queued"]), ("group", name, True))
        self.assertNotIn("runner_id", current)
        self.assertEqual((current["instance_id"], current["locally_queued"]), (name, False))
        with history._connect() as db:
            for table in ("fetcher_runs", "fetcher_hits"):
                self.assertEqual([r[0] for r in db.execute(f"SELECT DISTINCT run_id FROM {table}")], ["old"])

    def test_same_named_legacy_owner_is_not_counted_as_a_second_run(self):
        name = "recent-keyword_sample"
        self.batch(name, 100, "old", [(name, [41], [41])])
        self.archive(name, 200, "new", [41], [])
        self.assertEqual(len(self.history.history(name, 0, 300)), 2)
        totals = self.history.status(name, 0, 300)["totals"]
        self.assertEqual((totals["complete"], totals["candidates"], totals["unique_aids"]), (2, 2, 1))

    def test_replay_rejects_wrong_owner_even_if_aid_and_counts_match(self):
        first, second = "recent-uploader_101", "recent-uploader_102"
        manifest, path = self.batch("alpha", 100, "one", [(first, [41], [41]), (second, [42], [42])])
        outbox = path / "outbox.jsonl"
        rows = [json.loads(line) for line in outbox.read_text().splitlines()]
        rows[0]["aid"], rows[1]["aid"] = 42, 41
        outbox.write_text("".join(json.dumps(row) + "\n" for row in rows))
        with self.assertRaisesRegex(ValueError, "unobserved"):
            self.history.finish(manifest, path)
        rows[0]["metadata"]["runner_id"] = "other"
        outbox.write_text("".join(json.dumps(row) + "\n" for row in rows))
        with self.assertRaisesRegex(ValueError, "identity"):
            self.history.finish(manifest, path)
        self.assertEqual(self.history.trace(41)[0]["instance_id"], first)

    def test_replay_checks_counts_per_instance_and_rejects_duplicate_observations(self):
        first, second = "recent-uploader_101", "recent-uploader_102"
        manifest, path = self.batch("alpha", 100, "one", [(first, [41], [41]), (second, [41], [])])
        left, right = manifest["fetchers"]
        swapped = [dict(left, locally_queued=0), dict(right, locally_queued=1)]
        with self.assertRaisesRegex(ValueError, "locally_queued"):
            self.history.finish(dict(manifest, fetchers=swapped), path)
        with self.assertRaisesRegex(ValueError, "duplicate instance"):
            self.history.finish(dict(manifest, fetchers=[left, left]), path)
        candidates = path / "candidates.jsonl"
        candidates.write_text((candidates.read_text().splitlines()[0] + "\n") * 2)
        with self.assertRaisesRegex(ValueError, "duplicate observation"):
            self.history.finish(manifest, path)
        self.assertEqual([r["locally_queued"] for r in self.history.trace(41)], [True, False])

    def test_manual_and_skipped_runs_do_not_hide_missed_slots(self):
        slots = [("alpha", 100), ("alpha", 200), ("beta", 200), ("alpha", 290), ("beta", 300)]
        self.history.replace_upcoming(250, slots)
        self.history.plan(slots)
        self.history.start("alpha", "manual", 101, None)
        self.history.start("alpha", "busy", 201, 200)
        self.history.finish(dict(instance_id="alpha", run_id="busy", started_at=201,
                                 scheduled_at=200, finished_at=201, status="skipped",
                                 requests=0, failed_attempts=0, candidates=None, locally_queued=0),
                            self.root / "alpha" / "busy")
        history = History(self.root)
        totals = history.status(None, 100, 300)["totals"]
        self.assertEqual(totals["planned"], 4)
        self.assertEqual(totals["manual"], 1)
        self.assertEqual(totals["missing"], 2)
        self.assertEqual(totals["pending"], 1)
        self.assertEqual(totals["skipped"], 1)
        rows = history.history("alpha", 100, 300)
        self.assertEqual([r["status"] for r in rows], ["pending", "skipped", "running", "missing"])
        self.assertIsNone(rows[-1]["run_id"])
        self.assertIsNone(rows[-1]["candidates"])
        self.assertEqual(history.show("manual")["status"], "running")

    def test_previous_slot_schema_and_legacy_skip_remain_readable(self):
        root = self.root / "legacy"
        root.mkdir()
        db = sqlite3.connect(root / "schedule-history.sqlite")
        self.addCleanup(db.close)
        db.executescript("""
            CREATE TABLE slots(fetcher_id TEXT, scheduled_at INTEGER, PRIMARY KEY(fetcher_id, scheduled_at));
            INSERT INTO slots VALUES ('alpha', 100), ('alpha', 200);
        """)
        history = History(root)
        history.finish(dict(fetcher_id="alpha", run_id="old", scheduled_at=100, started_at=100,
                            finished_at=100, status="skipped", requests=0, failed_attempts=0,
                            candidates=None, locally_queued=0), root / "old")
        history.plan([("alpha", 400)], skipped=[("alpha", 300, "previous_pending")])
        rows = History(root).history("alpha", 0, 401)
        self.assertEqual([(r["status"], r["run_id"]) for r in rows],
                         [("pending", None), ("skipped", None), ("missing", None), ("skipped", "old")])
        history.end_session()
        self.assertEqual(history.history("alpha", 400, 401)[0]["status"], "missing")

    def test_replay_and_cross_instance_trace(self):
        self.history.plan([("alpha", 100), ("beta", 100), ("alpha", 200), ("later", 300)])
        self.history.start("alpha", "first", 101, 100)
        manifest, path = self.archive("alpha", 100, "first", [41, 42], [41, 42])
        self.history.finish(manifest, path)
        self.archive("beta", 100, "other", [42, 43], [42, 43])
        self.archive("alpha", 200, "next", [42], [])
        summary = self.history.status(None, 100, 300)
        self.assertEqual(summary["totals"]["unique_aids"], 3)
        self.assertEqual(summary["totals"]["locally_queued"], 4)
        self.assertEqual(summary["totals"]["complete"], 3)
        self.assertEqual(summary["instances"]["alpha"]["unique_aids"], 2)
        self.assertEqual(summary["instances"]["alpha"]["max_valid_gap_seconds"], 100)
        self.assertEqual(summary["instances"]["alpha"]["last_valid_at"], 200)
        self.assertEqual(summary["instances"]["later"]["next_scheduled_at"], 300)
        self.assertEqual(summary["instances"]["later"]["planned"], 0)
        self.assertEqual(self.history.status("alpha", 200, 300)["totals"]["unique_aids"], 1)
        self.assertEqual(self.history.show("first")["windows"], manifest["windows"])
        trace = self.history.trace("42")
        self.assertEqual([r["instance_id"] for r in trace], ["alpha", "beta", "alpha"])
        self.assertEqual([r["locally_queued"] for r in trace], [True, True, False])
        self.assertEqual(self.history.trace(44), [])

    def test_invalid_replay_preserves_the_index(self):
        manifest, path = self.archive("alpha", 100, "first", [41], [41])
        with self.assertRaisesRegex(ValueError, "identity"):
            self.history.finish(dict(manifest, instance_id="beta"), path)
        (path / "outbox.jsonl").write_text('{"aid":42,"metadata":{"run_id":"first","instance_id":"alpha"}}\n')
        with self.assertRaisesRegex(ValueError, "unobserved"):
            self.history.finish(manifest, path)
        self.assertEqual(self.history.trace(41)[0]["instance_id"], "alpha")

    def test_child_exit_only_marks_unfinished_runs(self):
        self.history.start("alpha", "first", 101, 100)
        self.history.record_outcome("alpha", 100, 110, "failed", "child exited with status -9")
        self.assertEqual(self.history.show("first")["status"], "failed")
        self.archive("alpha", 100, "first", [41], [41])
        self.history.record_outcome("alpha", 100, 111, "failed", "late child exit")
        self.assertEqual(self.history.show("first")["status"], "complete")

    def test_scheduler_outcomes_without_a_child_are_idempotent(self):
        self.history.plan([("alpha", 100), ("alpha", 200)], missed=[("beta", 100)])
        self.history.start("alpha", "manual", 100, None)
        self.assertFalse(self.history.decided("alpha", 100))
        self.history.plan([], skipped=[("alpha", 100, "previous_running")])
        self.history.plan([], skipped=[("alpha", 100, "previous_pending")])
        self.history.record_outcome("alpha", 100, 105, "failed", "duplicate event")
        self.assertFalse(self.history.decided("beta", 100))
        self.assertFalse(self.history.decided("alpha", 200))
        self.history.start("alpha", "launch", 200, 200)
        self.history.record_outcome("alpha", 200, 201, "failed", "launch failed")
        history = History(self.root)
        self.assertTrue(history.decided("alpha", 100))
        rows = history.history("alpha", 100, 300)
        self.assertEqual(len(rows), 3)
        skipped = next(row for row in rows if row["scheduled_at"] == 100)
        self.assertEqual((skipped["status"], skipped["skip_reason"]), ("skipped", "previous_running"))
        self.assertIsNone(skipped["run_id"])
        self.assertIsNone(skipped["directory"])
        self.assertEqual(history.show("launch")["status"], "failed")
        self.assertEqual(history.show("manual")["status"], "running")
        totals = history.status(None, 100, 300)["totals"]
        self.assertEqual((totals["skipped"], totals["failed"], totals["missing"]), (1, 1, 1))

    def test_timeout_preserves_run_identity_and_archived_results(self):
        self.history.start("alpha", "first", 103, 100)
        self.assertTrue(self.history.decided("alpha", 100))
        self.history.record_outcome("alpha", 100, 180, "timed_out", "deadline")
        self.history.record_outcome("alpha", 100, 181, "failed", "late child exit")
        self.archive("alpha", 200, "second", [41], [41])
        self.history.record_outcome("alpha", 200, 210, "timed_out", "late notification")
        detail = self.history.show("first")
        self.assertEqual((detail["started_at"], detail["finished_at"]), (103, 180))
        self.assertEqual((detail["status"], detail["error"]), ("timed_out", "deadline"))
        self.assertEqual(self.history.show("second")["status"], "complete")
        self.assertEqual(len(self.history.trace(41)), 1)
        rows = self.history.history("alpha", 100, 300)
        self.assertEqual([row["status"] for row in rows], ["complete", "timed_out"])
        summary = self.history.status("alpha", 100, 300)
        self.assertEqual(summary["totals"]["timed_out"], 1)
        self.assertEqual(summary["instances"]["alpha"]["timed_out"], 1)
        with self.assertRaises(ValueError):
            self.history.record_outcome("alpha", 300, 301, "complete", "")

    def test_replacing_future_slots_keeps_due_and_recovered_slots(self):
        self.history.plan([("alpha", 100), ("beta", 200), ("old", 300)])
        self.history.replace_upcoming(200, [("alpha", 100), ("added", 150), ("new", 400)])
        rows = self.history.history(None, 0, 500)
        self.assertEqual([r["scheduled_at"] for r in rows], [400, 200, 150, 100])
        self.assertEqual([r["status"] for r in rows], ["pending", "missing", "missing", "missing"])
        with self.assertRaises(sqlite3.IntegrityError):
            self.history.replace_upcoming(200, [("other", 250), ("invalid", None)])
        self.assertEqual(self.history.history(None, 0, 500), rows)
        self.history.replace_upcoming(200, [])
        self.assertEqual(len(self.history.history(None, 0, 500)), 3)
