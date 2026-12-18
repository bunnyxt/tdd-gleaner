"""Exercise the durable PostgreSQL handoff with synthetic HTTP responses."""

import json
import os
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from gleaner.fetcher import delivery
from gleaner.fetcher.cli import execute, parser
from gleaner.fetcher.config import Instance
from gleaner.fetcher.execution.runner import run_instance
from gleaner.fetcher.scheduling.history import History
from gleaner.fetcher.scheduling.scheduler import start
from gleaner.fetcher.templates.recent_keyword import RecentKeyword
from gleaner.fetcher.templates.submission import Submission
from tests.fetcher.database import candidate_rows, frozen_requests, setup_database
from tests.fetcher.fixtures import archive, ranking, reply, search


URL = "http://checker.invalid"


def accepted(count=1, status=202):
    return status, json.dumps(dict(request_id=81, items=count, queued=0, coalesced=0,
                                   reused=count, skipped=0)).encode()


class DeliveryQueueTest(unittest.TestCase):
    def setUp(self):
        self.db = setup_database(self)
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.history = History(self.root)
        self.env = patch.dict(os.environ, GLEANER_CHECKER_URL=URL)
        self.env.start()
        self.addCleanup(self.env.stop)
        self.instance = Instance("recent-keyword_example", "recent-keyword", True, "* * * * *",
                                 dict(keyword="Example", lookback_hours=[24]), "digest")

    def publish(self, *aids, uploader=False):
        instance = self.instance
        if uploader:
            instance = Instance("recent-uploader_5", "recent-uploader", True, "* * * * *",
                                dict(mid=5), "digest")
        listing = archive if uploader else search
        rows = [(aid, 108) for aid in aids]
        result = run_instance(self.root, instance, window=(100, 109),
                              config=dict(workers=[dict(id="sample", url="https://worker.invalid")]),
                              transport=Mock(return_value=listing(1, len(rows), *rows)))
        return result["run_id"]

    def test_disabled_runs_stay_local_even_after_enabling(self):
        with patch.dict(os.environ, GLEANER_CHECKER_URL=""):
            local = self.publish(1)
        self.assertEqual(self.history.show(local)["locally_queued"], 1)
        run = self.publish(1)
        self.assertEqual(self.history.show(run)["locally_queued"], 0)
        self.assertFalse(delivery.has_pending())
        self.assertEqual(len(self.history.trace(1)), 2)

    def test_partial_run_receipt_matches_candidate_and_releases_body(self):
        run = self.publish(41, None)
        first, = self.history.trace(41)
        self.assertTrue(first["locally_queued"])
        self.assertEqual(first["run_id"], run)
        self.assertEqual(self.history.show(run)["status"], "partial")
        with patch.object(delivery, "_post", return_value=accepted()) as post:
            self.assertTrue(delivery.deliver_one(URL))
            self.assertFalse(delivery.deliver_one(URL))
        body = json.loads(post.call_args.args[1])
        self.assertEqual(body["items"], candidate_rows(run, queued=True))
        self.assertEqual(body["source"], first["instance_id"])
        self.assertEqual(body["request_key"], f"{first['instance_id']}:{run}:0")
        self.assertIsNone(body["override"])
        self.assertEqual(self.history.show(run)["submitted"], 1)
        result = self.db.execute("SELECT body, receipt, accepted_at FROM delivery").fetchone()
        self.assertIsNone(result["body"])
        self.assertEqual(result["receipt"]["request_id"], 81)
        self.assertIsNotNone(result["accepted_at"])

    def test_sender_only_sees_committed_exports(self):
        enqueue = delivery.enqueue

        def inspect(db, source, run_id, submission):
            assignments = enqueue(db, source, run_id, submission)
            self.assertEqual(assignments, {41: 0})
            self.assertFalse(delivery.has_pending())
            self.assertIsNone(self.db.execute("SELECT 1 FROM exported_aid").fetchone())
            return assignments

        with patch.object(delivery, "enqueue", side_effect=inspect):
            self.publish(41)
        self.assertTrue(delivery.has_pending())
        self.assertEqual(self.db.execute("SELECT aid FROM exported_aid").fetchone()["aid"], 41)

    def test_target_is_checked_again_before_posting(self):
        self.publish(1)
        with patch.object(delivery, "_post") as post, self.assertRaisesRegex(ValueError, "original"):
            delivery.deliver_one("https://other.invalid")
        post.assert_not_called()
        self.assertTrue(delivery.has_pending())

    def test_retry_identical_chunk_after_restart_even_when_locally_deduplicated(self):
        with patch.object(delivery, "MAX_ITEMS", 1):
            run = self.publish(41, 42)
        now = self.history.show(run)["finished_at"]
        chunks = self.db.execute("SELECT aid, chunk FROM candidate WHERE run_id=%s ORDER BY aid", (run,)).fetchall()
        self.assertEqual(chunks, [dict(aid=41, chunk=0), dict(aid=42, chunk=1)])
        with patch.object(delivery, "_post", side_effect=[TimeoutError(), accepted(), accepted(status=200)]) as post:
            with self.assertLogs(delivery.LOG, "WARNING"):
                self.assertTrue(delivery.deliver_one(URL))
            self.assertTrue(delivery.deliver_one(URL))
            self.assertFalse(delivery.deliver_one(URL))
            self.assertEqual(self.history.show(self.publish(41, 42))["locally_queued"], 0)
            restarted = History(self.root)
            one, two = restarted.show(run)["deliveries"]
            self.assertEqual((one["last_error"], two["status"]), ("TimeoutError", "delivered"))
            self.assertEqual(restarted.show(run)["submitted"], 1)
            self.assertTrue(delivery.has_pending())
            self.db.execute("UPDATE delivery SET next_attempt_at=now() WHERE status='pending'")
            self.assertTrue(delivery.deliver_one(URL))
            self.assertFalse(delivery.deliver_one(URL))
        self.assertEqual(post.call_args_list[0], post.call_args_list[2])
        self.assertNotEqual(post.call_args_list[0], post.call_args_list[1])
        self.assertEqual([d["attempts"] for d in restarted.show(run)["deliveries"]], [2, 1])
        totals = restarted.status(None, 0, now + 600)["totals"]
        self.assertEqual((totals["submitted"], totals["delivery_pending"]), (2, 0))

    def test_same_aid_different_instances_and_terminal_conflict(self):
        first = self.publish(41)
        other = self.publish(41, uploader=True)
        with patch.object(delivery, "_post", side_effect=[(409, b""), accepted()]) as post:
            with self.assertLogs(delivery.LOG, "WARNING"):
                self.assertTrue(delivery.deliver_one(URL))
            self.assertTrue(delivery.deliver_one(URL))
        self.assertFalse(delivery.has_pending())
        failed, = self.history.show(first)["deliveries"]
        stored = self.db.execute("SELECT body FROM delivery WHERE status='failed'").fetchone()
        self.assertEqual(stored["body"], post.call_args_list[0].args[1])
        self.assertEqual((failed["status"], failed["last_error"]), ("failed", "HTTP 409"))
        issues = execute(self.root, parser("test").parse_args(["history", "--issues"]))
        self.assertEqual([(r["run_id"], r["delivery_failed"]) for r in issues], [(first, 1)])
        body = json.loads(post.call_args.args[1])
        self.assertEqual(body["items"][0]["metadata"]["mid"], "5")
        self.assertEqual(self.history.show(other)["submitted"], 1)

    def test_bad_receipts_and_transient_responses_remain_pending(self):
        run = self.publish(41)
        for result in [(429, b""), (503, b""), (200, b"not json"), accepted(2),
                       (202, b'{"request_id":1,"items":1}')]:
            self.db.execute("UPDATE delivery SET next_attempt_at=now() WHERE status='pending'")
            with self.assertLogs(delivery.LOG), patch.object(delivery, "_post", return_value=result):
                self.assertTrue(delivery.deliver_one(URL))
            after, = self.history.show(run)["deliveries"]
            self.assertEqual(after["status"], "pending")
            self.assertEqual(after["next_attempt_at"] - after["last_attempt_at"], 10 * 2 ** (after["attempts"] - 1))
            self.assertEqual(self.history.show(run)["submitted"], 0)

    def test_ranking_override_is_request_level_only(self):
        inst = Instance("evocalrank_example", "evocalrank", True, "* * * * *", dict(issues=[1]), "digest")
        run_instance(self.root, inst, config={}, transport=Mock(return_value=reply(ranking(1))))
        body = json.loads(self.db.execute("SELECT body FROM delivery").fetchone()["body"])
        self.assertEqual((body["mode"], body["override"]), ("new", "force_include"))
        self.assertEqual({item["aid"] for item in body["items"]}, {10, 9007199254740993})
        for item in body["items"]:
            self.assertEqual(set(item), {"aid", "metadata"})
            self.assertEqual(item["metadata"]["origins"][0]["issue"], 1)

    def test_chunk_boundaries_include_envelope_and_utf8_bytes(self):
        rows = [dict(aid=i, metadata=dict(keyword="é")) for i in range(1, 1002)]
        submission = Submission(metadata={"batch": "example"}, items=rows)
        parts = list(delivery.chunks("example", "run", submission))
        self.assertEqual([p[2] for p in parts], [1000, 1])
        limit = len(parts[0][3])
        with patch.object(delivery, "MAX_BODY", limit - 1):
            smaller = list(delivery.chunks("example", "run", submission))
        self.assertEqual([p[2] for p in smaller], [999, 2])
        self.assertTrue(all(len(p[3]) < limit for p in smaller))
        self.assertEqual([item for p in smaller for item in json.loads(p[3])["items"]], rows)

    def test_template_controls_both_metadata_levels_and_override_across_chunks(self):
        def custom(template, run, candidates):
            return Submission(metadata={"batch": "sample"}, override="force_include",
                              items=[dict(aid=int(aid), metadata={"key": aid}) for aid in candidates])

        with patch.object(RecentKeyword, "submission", custom), patch.object(delivery, "MAX_ITEMS", 1):
            run = self.publish(41, 42)
        bodies = frozen_requests(self.db, run)
        self.assertEqual(len(bodies), 2)
        for number, body in enumerate(bodies):
            aid = 41 + number
            self.assertEqual(body, dict(request_key=f"{self.instance.instance_id}:{run}:{number}",
                                        source=self.instance.instance_id, mode="new", override="force_include",
                                        metadata={"batch": "sample"},
                                        items=[dict(aid=aid, metadata={"key": str(aid)})]))
            self.assertTrue(self.history.trace(aid)[0]["origins"])

    def test_changed_export_ids_roll_back_with_the_submission(self):
        wrong = Submission(metadata={}, items=[dict(aid=42, metadata={})])
        with patch.object(RecentKeyword, "submission", return_value=wrong), \
                self.assertRaisesRegex(ValueError, "preserve exported aids"):
            self.publish(41)
        self.assertFalse(delivery.has_pending())
        self.assertFalse(self.history.trace(41))
        self.assertEqual(self.history.show(self.publish(41))["locally_queued"], 1)

    def test_invalid_submission_cannot_smuggle_an_item_override(self):
        with self.assertRaises(ValueError):
            Submission(metadata={}, items=[dict(aid=1, metadata={}, force_include=True)])
        with self.assertRaises(ValueError):
            Submission(metadata={}, items=[], override="invalid")

    def test_oversized_item_is_visible_without_posting(self):
        with patch.object(delivery, "MAX_BODY", 1):
            run = self.publish(1)
        item, = self.history.show(run)["deliveries"]
        self.assertEqual((item["status"], item["attempts"]), ("failed", 0))
        self.assertFalse(delivery.has_pending())

    def test_scheduler_drains_from_a_background_thread_after_instances_retire(self):
        run = self.publish(41)
        sending = threading.Event()
        release = threading.Event()

        def post(url, body):
            sending.set()
            release.wait(5)
            return accepted()

        def tick(scheduler):
            self.assertTrue(sending.wait(5))
            # Sending happens outside a database transaction and the child pool.
            with self.db.transaction():
                self.db.execute("LOCK TABLE delivery IN ACCESS EXCLUSIVE MODE NOWAIT")
            self.assertFalse(scheduler.instances)
            self.assertFalse(scheduler.children)
            release.set()
            scheduler.stopping = True

        with patch("gleaner.fetcher.scheduling.scheduler.instances", return_value={}), \
                patch("gleaner.fetcher.scheduling.scheduler.Scheduler.tick", tick), \
                patch("gleaner.fetcher.scheduling.scheduler.time.sleep"), \
                patch.object(delivery, "_post", side_effect=post) as send:
            start(self.root)
        self.assertEqual(send.call_count, 1)
        self.assertEqual(self.history.show(run)["submitted"], 1)

    def test_origin_errors_do_not_echo_configuration(self):
        for value in ("https://example.invalid:private-value", "https://[private-value]"):
            with patch.dict(os.environ, GLEANER_CHECKER_URL=value), self.assertRaises(ValueError) as error:
                delivery.checker_url()
            self.assertNotIn("private-value", str(error.exception))

    def test_invalid_config_rejected_before_discovery(self):
        for value in ("file:///example", "http://example.invalid/path", "https://user@example.invalid"):
            with patch.dict(os.environ, GLEANER_CHECKER_URL=value), self.assertRaises(ValueError):
                self.publish(41)
        self.assertEqual(self.history.history(None, 0, 4_000_000_000), [])

    def test_manual_run_cannot_silently_drop_or_redirect_exports(self):
        self.publish(41)
        for value in ("", "https://other.invalid"):
            with patch.dict(os.environ, GLEANER_CHECKER_URL=value), self.assertRaisesRegex(ValueError, "original"):
                self.publish(42)
        with patch.dict(os.environ, GLEANER_CHECKER_URL=URL + "/"):
            self.assertEqual(self.history.show(self.publish(42))["locally_queued"], 1)
