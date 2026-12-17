"""Exercise the durable handoff without requiring a database server or network."""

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
from gleaner.fetcher.execution.state import recover_publications
from gleaner.fetcher.scheduling.history import History
from gleaner.fetcher.scheduling.scheduler import start
from gleaner.util import sha256_file
from tests.test_evocalrank import ranking
from tests.test_fetcher_delivery import archive, reply, search


URL = "http://checker.invalid"


def accepted(count=1, status=202):
    return status, json.dumps(dict(request_id=81, items=count, queued=0, coalesced=0,
                                   reused=count, skipped=0)).encode()


class DeliveryQueueTest(unittest.TestCase):
    def setUp(self):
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

    def test_disabled_runs_stay_local_even_if_recovered_after_enabling(self):
        with patch.dict(os.environ, GLEANER_CHECKER_URL=""):
            with patch.object(Path, "rename", side_effect=OSError("interrupted")):
                with self.assertRaises(OSError):
                    self.publish(1)
        run = self.publish(1)
        self.assertEqual(self.history.show(run)["locally_queued"], 0)
        self.assertIsNone(self.history.next_delivery(2**62))
        self.assertEqual(len(self.history.trace(1)), 2)

    def test_pending_publication_keeps_opt_in_and_receipt_across_reindexing(self):
        with patch.object(History, "finish", side_effect=OSError("interrupted")):
            with self.assertRaises(OSError):
                self.publish(41, None)
        self.assertIsNone(self.history.next_delivery(2**62))
        recover_publications(History(self.root))
        first, = [r for r in self.history.trace(41) if r["locally_queued"]]
        path = self.root / first["directory"]
        manifest = json.loads((path / "manifest.json").read_text())
        self.assertEqual(manifest["status"], "partial")
        with patch.object(delivery, "_post", return_value=accepted()) as post:
            self.assertTrue(delivery.deliver_one(self.history, URL))
            self.history.finish(manifest, path)
            self.assertFalse(delivery.deliver_one(self.history, URL))
        body = json.loads(post.call_args.args[1])
        self.assertEqual(body["items"], [json.loads((path / "outbox.jsonl").read_text())])
        self.assertEqual(body["source"], first["instance_id"])
        self.assertEqual(body["request_key"], f"{first['instance_id']}:{first['run_id']}:0")
        self.assertIsNone(body["override"])
        self.assertEqual(self.history.show(first["run_id"])["submitted"], 1)
        for line in (path / "CHECKSUMS.sha256").read_text().splitlines():
            digest, file = line.split("  ")
            self.assertEqual(sha256_file(path / file), digest)

    def test_retry_identical_chunk_after_restart_even_when_locally_deduplicated(self):
        with patch.object(delivery, "MAX_ITEMS", 1):
            run = self.publish(41, 42)
        now = self.history.show(run)["finished_at"]
        with patch.object(delivery, "_post", side_effect=[TimeoutError(), accepted(), accepted(status=200)]) as post:
            with self.assertLogs(delivery.LOG, "WARNING"):
                self.assertTrue(delivery.deliver_one(self.history, URL))
            self.assertTrue(delivery.deliver_one(self.history, URL))
            self.assertFalse(delivery.deliver_one(self.history, URL))
            self.assertEqual(self.history.show(self.publish(41, 42))["locally_queued"], 0)
            restarted = History(self.root)
            one, two = restarted.show(run)["deliveries"]
            self.assertEqual((one["last_error"], two["status"]), ("TimeoutError", "delivered"))
            self.assertEqual(restarted.show(run)["submitted"], 1)
            with patch("time.time", return_value=one["next_attempt_at"]):
                self.assertTrue(delivery.deliver_one(restarted, URL))
                self.assertFalse(delivery.deliver_one(restarted, URL))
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
                self.assertTrue(delivery.deliver_one(self.history, URL))
            self.assertTrue(delivery.deliver_one(self.history, URL))
        self.assertIsNone(self.history.next_delivery(2**62))
        failed, = self.history.show(first)["deliveries"]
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
            pending, = self.history.show(run)["deliveries"]
            with patch("time.time", return_value=pending["next_attempt_at"]), self.assertLogs(delivery.LOG):
                with patch.object(delivery, "_post", return_value=result):
                    self.assertTrue(delivery.deliver_one(self.history, URL))
            after, = self.history.show(run)["deliveries"]
            self.assertEqual(after["status"], "pending")
            self.assertGreater(after["next_attempt_at"], pending["next_attempt_at"])
            self.assertEqual(self.history.show(run)["submitted"], 0)

    def test_ranking_override_is_request_level_only(self):
        inst = Instance("evocalrank_example", "evocalrank", True, "* * * * *", dict(issues=[1]), "digest")
        run_instance(self.root, inst, config={}, transport=Mock(return_value=reply(ranking(1))))
        body = json.loads(self.history.next_delivery(2**62)["body"])
        self.assertEqual((body["mode"], body["override"]), ("new", "force_include"))
        self.assertEqual({item["aid"] for item in body["items"]}, {10, 9007199254740993})
        for item in body["items"]:
            self.assertEqual(set(item), {"aid", "metadata"})
            self.assertEqual(item["metadata"]["origins"][0]["issue"], 1)

    def test_chunk_boundaries_include_envelope_and_utf8_bytes(self):
        manifest = dict(instance_id="example", run_id="run", template="recent-keyword")
        rows = [dict(aid=i, metadata=dict(template="recent-keyword", keyword="é")) for i in range(1, 1002)]
        parts = list(delivery.chunks(manifest, rows))
        self.assertEqual([p[2] for p in parts], [1000, 1])
        limit = len(parts[0][3])
        with patch.object(delivery, "MAX_BODY", limit - 1):
            smaller = list(delivery.chunks(manifest, rows))
        self.assertEqual([p[2] for p in smaller], [999, 2])
        self.assertTrue(all(len(p[3]) < limit for p in smaller))
        self.assertEqual([item for p in smaller for item in json.loads(p[3])["items"]], rows)
        with self.assertRaises(ValueError):
            list(delivery.chunks(manifest, [dict(rows[0], force_include=True)]))

    def test_oversized_item_is_visible_without_posting(self):
        with patch.object(delivery, "MAX_BODY", 1):
            run = self.publish(1)
        item, = self.history.show(run)["deliveries"]
        self.assertEqual((item["status"], item["attempts"]), ("failed", 0))
        self.assertIsNone(self.history.next_delivery(2**62))

    def test_scheduler_sends_from_a_single_background_thread(self):
        run = self.publish(41)
        sending = threading.Event()
        release = threading.Event()

        def post(url, body):
            sending.set()
            release.wait(5)
            return accepted()

        def tick(scheduler):
            self.assertTrue(sending.wait(5))
            # No network wait holds a SQLite write lock or consumes a child slot.
            scheduler.history.plan([("example", 10)])
            self.assertFalse(scheduler.children)
            release.set()
            scheduler.stopping = True

        with patch("gleaner.fetcher.scheduling.scheduler.instances", return_value={"example": self.instance}), \
                patch("gleaner.fetcher.scheduling.scheduler.ticks", return_value=iter([2**62])), \
                patch("gleaner.fetcher.scheduling.scheduler.Scheduler.tick", tick), \
                patch("gleaner.fetcher.scheduling.scheduler.time.sleep"), \
                patch.object(delivery, "_post", side_effect=post) as send:
            start(self.root)
        self.assertEqual(send.call_count, 1)
        self.assertEqual(self.history.show(run)["submitted"], 1)

    def test_invalid_config_rejected_before_discovery(self):
        for value in ("file:///example", "http://example.invalid/path", "https://user@example.invalid"):
            with patch.dict(os.environ, GLEANER_CHECKER_URL=value), self.assertRaises(ValueError):
                self.publish(41)
        self.assertEqual(self.history.history(None, 0, 2**62), [])

    def test_manual_run_cannot_silently_drop_or_redirect_exports(self):
        self.publish(41)
        for value in ("", "https://other.invalid"):
            with patch.dict(os.environ, GLEANER_CHECKER_URL=value), self.assertRaisesRegex(ValueError, "original"):
                self.publish(42)
        with patch.dict(os.environ, GLEANER_CHECKER_URL=URL + "/"):
            self.assertEqual(self.history.show(self.publish(42))["locally_queued"], 1)
