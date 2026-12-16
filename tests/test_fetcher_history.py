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

    def archive(self, fetcher_id, scheduled, run_id, hits, new):
        path = self.root / fetcher_id / run_id
        path.mkdir(parents=True)
        for name, aids in (("candidates", hits), ("outbox", new)):
            with (path / f"{name}.jsonl").open("w") as stream:
                for aid in aids:
                    print(json.dumps({"aid": aid, "metadata": {"origins": []}}), file=stream)
        manifest = dict(fetcher_id=fetcher_id, run_id=run_id, started_at=scheduled + 1,
                        scheduled_at=scheduled, finished_at=scheduled + 3, status="complete",
                        requests=2, failed_attempts=0, candidates=len(hits),
                        locally_queued=len(new), windows=[{"lookback_hours": 2}])
        (path / "manifest.json").write_text(json.dumps(manifest))
        self.history.finish(manifest, path)
        return manifest, path

    def test_manual_and_skipped_runs_do_not_hide_missed_slots(self):
        slots = [("alpha", 100), ("alpha", 200), ("beta", 200), ("alpha", 290), ("beta", 300)]
        self.history.plan(slots)
        self.history.plan(slots)
        self.history.start("alpha", "manual", 101, None)
        self.history.start("alpha", "busy", 201, 200)
        self.history.finish(dict(fetcher_id="alpha", run_id="busy", started_at=201,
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
        self.assertEqual([r["fetcher_id"] for r in trace], ["alpha", "beta", "alpha"])
        self.assertEqual([r["locally_queued"] for r in trace], [True, True, False])
        self.assertEqual(self.history.trace(44), [])

    def test_invalid_replay_preserves_the_index(self):
        manifest, path = self.archive("alpha", 100, "first", [41], [41])
        with self.assertRaisesRegex(ValueError, "identity"):
            self.history.finish(dict(manifest, fetcher_id="beta"), path)
        (path / "outbox.jsonl").write_text('{"aid": 42}\n')
        with self.assertRaisesRegex(ValueError, "unobserved"):
            self.history.finish(manifest, path)
        self.assertEqual(self.history.trace(41)[0]["fetcher_id"], "alpha")

    def test_child_exit_only_marks_unfinished_runs(self):
        self.history.start("alpha", "first", 101, 100)
        self.history.record_outcome("alpha", 100, 110, "failed", "child exited with status -9")
        self.assertEqual(self.history.show("first")["status"], "failed")
        self.archive("alpha", 100, "first", [41], [41])
        self.history.record_outcome("alpha", 100, 111, "failed", "late child exit")
        self.assertEqual(self.history.show("first")["status"], "complete")

    def test_scheduler_outcomes_without_a_child_are_idempotent(self):
        self.history.plan([("alpha", 100), ("alpha", 200), ("beta", 100)])
        self.history.start("alpha", "manual", 100, None)
        self.assertFalse(self.history.has_run("alpha", 100))
        self.history.record_outcome("alpha", 100, 102, "skipped", "busy")
        self.history.record_outcome("alpha", 100, 105, "failed", "duplicate event")
        self.assertFalse(self.history.has_run("beta", 100))
        self.assertFalse(self.history.has_run("alpha", 200))
        self.history.record_outcome("alpha", 200, 201, "failed", "launch failed")
        history = History(self.root)
        self.assertTrue(history.has_run("alpha", 100))
        rows = history.history("alpha", 100, 300)
        self.assertEqual(len(rows), 3)
        skipped = next(row for row in rows if row["scheduled_at"] == 100)
        detail = history.show(skipped["run_id"])
        self.assertEqual((detail["started_at"], detail["finished_at"]), (102, 102))
        self.assertEqual((detail["status"], detail["error"]), ("skipped", "busy"))
        self.assertIsNone(detail["directory"])
        self.assertEqual(history.show("manual")["status"], "running")
        totals = history.status(None, 100, 300)["totals"]
        self.assertEqual((totals["skipped"], totals["failed"], totals["missing"]), (1, 1, 1))

    def test_timeout_preserves_run_identity_and_archived_results(self):
        self.history.start("alpha", "first", 103, 100)
        self.assertTrue(self.history.has_run("alpha", 100))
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
        self.assertTrue(all(r["status"] == "missing" for r in rows))
        with self.assertRaises(sqlite3.IntegrityError):
            self.history.replace_upcoming(200, [("other", 250), ("invalid", None)])
        self.assertEqual(self.history.history(None, 0, 500), rows)
        self.history.replace_upcoming(200, [])
        self.assertEqual(len(self.history.history(None, 0, 500)), 3)
