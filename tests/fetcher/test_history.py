"""Schedule and reporting invariants against an isolated PostgreSQL schema."""

import json
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from uuid import uuid4

from gleaner.fetcher.config import Instance
from gleaner.fetcher.database import bind_instances
from gleaner.fetcher.scheduling.history import History
from tests.fetcher.database import setup_database


class HistoryTest(unittest.TestCase):
    def setUp(self):
        self.db = setup_database(self)
        private = tempfile.TemporaryDirectory()
        self.addCleanup(private.cleanup)
        self.root = Path(private.name)
        self.history = History(self.root)
        self.instances = {name: Instance(name, "recent-keyword", True, "5m",
                                         dict(keyword=name, lookback_hours=[1]), "example")
                          for name in ("alpha", "beta", "later")}
        bind_instances(self.db, self.instances.values())

    def reserve(self, name, due):
        run = uuid4().hex
        self.assertTrue(self.history.start(name, run, (due or 400) + 1, due))
        return run

    def observe(self, name, due, hits, new):
        run = self.reserve(name, due)
        self.db.execute("""
            UPDATE schedule_history SET status='complete', finished_at=started_at + interval '1 second',
                requests=2, failed_attempts=0, candidates=%s, locally_queued=%s, delivery_enabled=false,
                params='{"params":{"lookback_hours":[1]},"interval_seconds":300,"timezone":"UTC"}',
                windows='[{"lookback_hours":1}]' WHERE run_id=%s
        """, (len(hits), len(new), run))
        for aid in hits:
            self.db.execute("""
                INSERT INTO candidate (run_id, aid, discovered_at, published_at, origins, locally_queued)
                VALUES (%s, %s, to_timestamp(%s), to_timestamp(5), '[{"page":1},{"page":2}]', %s)
            """, (run, aid, (due or 400) + 2, aid in new))
        return run

    def test_trace_truncates_subseconds_like_run_timestamps(self):
        run = self.observe("alpha", None, [41], [41])
        self.db.execute("UPDATE candidate SET discovered_at=to_timestamp(402.9) WHERE run_id=%s", (run,))
        self.assertEqual(self.history.trace(41)[0]["discovered_at"], 402)

    def test_status_counts_unique_video_across_instances_and_manual_hits(self):
        self.history.plan([("alpha", 100), ("beta", 100), ("alpha", 200), ("later", 500)])
        first = self.observe("alpha", 100, [41, 42], [41, 42])
        self.observe("beta", 100, [42, 43], [42, 43])
        self.observe("alpha", 200, [42], [])
        self.observe("alpha", None, [44], [44])
        summary = self.history.status(None, 100, 500)
        self.assertEqual(summary["totals"]["unique_aids"], 4)
        self.assertEqual(summary["totals"]["locally_queued"], 5)
        self.assertEqual(summary["totals"]["candidates"], 6)
        self.assertEqual(summary["totals"]["complete"], 4)
        self.assertEqual(summary["totals"]["manual"], 1)
        self.assertEqual(summary["instances"]["alpha"]["unique_aids"], 3)
        self.assertEqual(summary["instances"]["alpha"]["max_valid_gap_seconds"], 100)
        self.assertEqual(summary["instances"]["alpha"]["last_valid_at"], 200)
        self.assertEqual(summary["instances"]["later"]["next_scheduled_at"], 500)
        self.assertEqual(summary["instances"]["later"]["planned"], 0)
        self.assertEqual(self.history.status("alpha", 200, 300)["totals"]["unique_aids"], 1)
        self.assertEqual(self.history.status("absent", 0, 500)["instances"], {})
        detail = self.history.show(first)
        self.assertEqual(detail["run_id"], first)
        self.assertEqual(detail["windows"], [{"lookback_hours": 1}])
        self.assertEqual(detail["interval_seconds"], 300)
        self.assertEqual(detail["params"], {"lookback_hours": [1]})
        self.assertEqual(detail["submitted"], 0)
        self.assertNotIn("directory", detail)
        self.assertNotIn("runner_id", detail)
        trace = self.history.trace("42")
        self.assertEqual([r["instance_id"] for r in trace], ["alpha", "beta", "alpha"])
        self.assertEqual([r["locally_queued"] for r in trace], [True, True, False])
        self.assertEqual(trace[0]["origins"], [{"page": 1}, {"page": 2}])
        self.assertEqual((trace[0]["discovered_at"], trace[0]["published_at"]), (102, 5))
        self.assertIsNone(self.history.trace(44)[0]["scheduled_at"])
        self.assertEqual(self.history.trace(45), [])
        json.dumps([detail, summary, trace])
        with self.assertRaisesRegex(ValueError, "unknown"):
            self.history.show(uuid4().hex)

    def test_delivery_counts_per_run_and_per_chunk_without_counting_each_item_twice(self):
        self.history.plan([("alpha", 100)])
        run = self.observe("alpha", 100, [41, 42, 43, 44], [41, 42, 43, 44])
        self.db.execute("UPDATE schedule_history SET delivery_enabled=true WHERE run_id=%s", (run,))
        self.db.execute("""
            INSERT INTO delivery(run_id, chunk, request_key, items, body, status, next_attempt_at,
                                 checker_request_id, receipt, accepted_at) VALUES
            (%s, 0, 'a', 2, NULL, 'delivered', NULL, 8, '{"request_id":8}', now()),
            (%s, 1, 'b', 1, 'pending', 'pending', now(), NULL, NULL, NULL),
            (%s, 2, 'c', 1, 'failed', 'failed', NULL, NULL, NULL, NULL)
        """, (run, run, run))
        self.db.execute("UPDATE candidate SET chunk=greatest(aid-42, 0) WHERE run_id=%s", (run,))
        detail = self.history.show(run)
        summary = self.history.status(None, 0, 200)
        record, = self.history.history("alpha", 0, 200)
        for row in (detail, summary["totals"], summary["instances"]["alpha"], record):
            self.assertEqual((row["submitted"], row["delivery_pending"], row["delivery_failed"]), (2, 1, 1))
        self.assertEqual(detail["deliveries"][0]["request_id"], 8)
        self.assertNotIn("body", detail["deliveries"][1])
        self.assertEqual(self.history.trace(42)[0]["request_id"], 8)
        self.assertEqual(self.history.trace(44)[0]["delivery_status"], "failed")
        json.dumps([detail, record, summary])

    def test_manual_and_skipped_runs_do_not_fill_missing_slots(self):
        self.history.plan([("alpha", 200), ("alpha", 290), ("beta", 300)],
                          missed=[("alpha", 100), ("beta", 200)])
        manual = self.reserve("alpha", None)
        busy = self.reserve("alpha", 200)
        self.db.execute("""
            UPDATE schedule_history SET status='skipped', skip_reason='instance_busy',
                finished_at=started_at WHERE run_id=%s
        """, (busy,))
        totals = self.history.status(None, 100, 500)["totals"]
        self.assertEqual((totals["planned"], totals["manual"]), (5, 1))
        self.assertEqual((totals["missing"], totals["pending"], totals["skipped"]), (2, 2, 1))
        rows = self.history.history("alpha", 100, 500)
        self.assertEqual([r["status"] for r in rows], ["running", "pending", "skipped", "missing"])
        self.assertEqual(rows[0]["trigger"], "manual")
        self.assertEqual(rows[2]["run_id"], busy)
        self.assertIsNone(rows[-1]["run_id"])
        self.assertIsNone(rows[-1]["candidates"])
        self.history.interrupted(manual, 420, 2, 1)
        self.assertEqual(self.history.show(manual)["failed_attempts"], 1)

    def test_a_slot_is_resolved_once_even_after_restart(self):
        self.history.plan([("alpha", 100), ("alpha", 200)], missed=[("beta", 100)])
        self.history.plan([], skipped=[("alpha", 100, "previous_running")])
        self.history.plan([], skipped=[("alpha", 100, "previous_pending")])
        self.history.plan([("alpha", 100), ("beta", 100)])
        self.assertFalse(self.history.start("alpha", uuid4().hex, 101, 100))
        self.assertFalse(self.history.start("beta", uuid4().hex, 101, 100))
        run = self.reserve("alpha", 200)
        history = History(self.root)
        self.assertFalse(history.start("alpha", uuid4().hex, 202, 200))
        history.record_outcome(run, 205, "failed", "launch failed")
        history.plan([("alpha", 200)])
        self.assertFalse(history.start("alpha", uuid4().hex, 206, 200))
        rows = history.history(None, 100, 300)
        self.assertEqual(len(rows), 3)
        self.assertEqual((rows[1]["status"], rows[1]["skip_reason"]), ("skipped", "previous_running"))
        self.assertIsNone(rows[1]["run_id"])
        self.assertEqual(history.show(run)["status"], "failed")
        totals = history.status(None, 100, 300)["totals"]
        self.assertEqual((totals["skipped"], totals["failed"], totals["missing"]), (1, 1, 1))

    def test_only_one_connection_can_claim_the_same_planned_slot(self):
        self.history.plan([("alpha", 100)])
        runs = [uuid4().hex for _ in range(2)]
        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(lambda key: self.history.start("alpha", key, 101, 100), runs))
        self.assertCountEqual(results, [True, False])
        active, = self.history.unfinished()
        self.assertEqual(active["run_id"], runs[results.index(True)])

    def test_batch_replacement_keeps_the_next_time_for_every_instance(self):
        instances = {f"recent-uploader_{i}": Instance(f"recent-uploader_{i}", "recent-uploader", True,
                                                     "30d", {"mid": i}, "example")
                     for i in range(1, 10_001)}
        slots = [(name, 100 + idx) for idx, name in enumerate(instances)]
        self.history.replace_upcoming(100, instances, "UTC", None, slots, [])
        self.assertEqual({row["instance_id"]: row["last_slot"] for row in self.history.previous_schedules()},
                         dict(slots))
        self.assertEqual(self.db.execute("SELECT count(*) AS n FROM schedule_history").fetchone()["n"], 10_000)

    def test_timeout_preserves_run_identity_and_committed_results(self):
        self.history.plan([("alpha", 100), ("alpha", 200)])
        first = self.reserve("alpha", 100)
        self.history.record_outcome(first, 180, "timed_out", "deadline")
        self.history.record_outcome(first, 181, "failed", "late child exit")
        second = self.observe("alpha", 200, [41], [41])
        self.history.record_outcome(second, 210, "timed_out", "late notification")
        detail = self.history.show(first)
        self.assertEqual((detail["started_at"], detail["finished_at"]), (101, 180))
        self.assertEqual((detail["status"], detail["error"]), ("timed_out", "deadline"))
        self.assertEqual(self.history.show(second)["status"], "complete")
        self.assertEqual(len(self.history.trace(41)), 1)
        self.assertEqual(self.history.status("alpha", 100, 300)["totals"]["timed_out"], 1)
        with self.assertRaises(ValueError):
            self.history.record_outcome(first, 301, "complete", "")

    def test_replacing_future_slots_is_atomic_and_keeps_elapsed_slots(self):
        from psycopg.errors import ForeignKeyViolation

        self.history.plan([("alpha", 100), ("beta", 200), ("later", 300)])
        self.history.replace_upcoming(201, self.instances, "UTC", None, [("later", 400)], [("beta", 150)])
        rows = self.history.history(None, 0, 500)
        self.assertEqual([r["scheduled_at"] for r in rows], [400, 200, 150, 100])
        self.assertEqual([r["status"] for r in rows], ["pending", "missing", "missing", "missing"])
        with self.assertRaises(ForeignKeyViolation):
            self.history.replace_upcoming(201, self.instances, "UTC", None, [("unknown", 250)], [])
        self.assertEqual(self.history.history(None, 0, 500), rows)
        self.history.replace_upcoming(201, {}, "UTC", None, [], [])
        self.assertEqual(len(self.history.history(None, 0, 500)), 3)
        self.assertEqual(self.history.previous_schedules(), [])
        self.assertEqual(self.db.execute("SELECT count(*) AS n FROM instance").fetchone()["n"], 3)

    def test_missed_slots_are_written_in_batches(self):
        from unittest.mock import patch

        import gleaner.fetcher.scheduling.history as history_mod

        missed = [("alpha", 100 + index) for index in range(5)]
        sizes = []
        real_write = history_mod._write_slot_rows

        def record(db, rows):
            sizes.append(len(rows))
            return real_write(db, rows)

        with patch.object(history_mod, "SLOT_BATCH", 2), \
                patch.object(history_mod, "_write_slot_rows", side_effect=record):
            self.history.replace_upcoming(200, self.instances, "UTC", None, [("later", 400)], missed)
        # One pending slot, then five missed slots as 2 + 2 + 1 under SLOT_BATCH=2.
        self.assertEqual(sizes, [1, 2, 2, 1])
        rows = self.history.history("alpha", 0, 500)
        self.assertEqual([row["scheduled_at"] for row in rows], [104, 103, 102, 101, 100])
        self.assertEqual({row["status"] for row in rows}, {"missing"})
        planned = {row["instance_id"]: row["last_slot"] for row in self.history.previous_schedules()}
        self.assertEqual(planned["alpha"], 104)
