import json
import tempfile
import unittest
import uuid
from importlib.util import find_spec
from pathlib import Path
from unittest.mock import Mock, patch

from gleaner.fetcher.config import Instance, load_registry
from gleaner.fetcher.database import bind_instance
from gleaner.fetcher.execution.runner import run_instance
from gleaner.fetcher.execution.runtime import instance_lock
from gleaner.fetcher.scheduling.history import History
from tests.fetcher.database import candidate_rows, setup_database
from tests.fetcher.listings import END, PARAMS, archive, page, post


class RunnerTest(unittest.TestCase):
    def setUp(self):
        self.db = setup_database(self)
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.instance = Instance("example", "recent-keyword", True, "*/5 * * * *", PARAMS, "digest")
        self.config = {"workers": [{"id": "example", "url": "https://example.invalid"}]}
        clock = patch("time.time", return_value=END)
        clock.start()
        self.addCleanup(clock.stop)

    def run_sample(self):
        transport = Mock(side_effect=[page((1, 12))] + [(412, b"unavailable")] * 4 +
                         [page((1, 12), (2, 18))])
        return run_instance(self.root, self.instance, config=self.config, transport=transport, sleep=lambda _: None)

    def test_partial_batch_is_committed_and_replay_does_not_duplicate(self):
        first = self.run_sample()
        self.assertEqual(first["status"], "partial")
        self.assertEqual((first["requests"], first["failed_attempts"]), (6, 4))
        self.assertNotIn("example.invalid", json.dumps(first))
        self.assertEqual((first["locally_queued"], first["submitted"]), (2, 0))
        history = History(self.root)
        self.assertFalse(list(self.root.rglob("*.sqlite")))
        self.assertFalse(list(self.root.rglob("*.jsonl")))
        item = candidate_rows(first["run_id"], queued=True)[0]
        self.assertEqual(item["metadata"]["instance_id"], self.instance.instance_id)
        self.assertEqual(len(item["metadata"]["origins"]), 2)
        self.assertEqual(self.run_sample()["locally_queued"], 0)
        self.assertEqual(len(history.trace(1)), 2)

    def test_worker_failure_is_recorded_without_losing_other_windows(self):
        transport = Mock(side_effect=[
            page((1, 12)), (502, b"", "response_too_large"), (504, b"", "timeout"), page((2, 18)),
        ])
        result = run_instance(self.root, self.instance, config=self.config, transport=transport, sleep=lambda _: None)
        self.assertEqual((result["status"], result["requests"], result["locally_queued"]), ("partial", 4, 2))
        attempts = History(self.root).show(result["run_id"])["attempts"]
        self.assertEqual(attempts[1]["detail"], "worker_response_too_large")
        self.assertEqual(attempts[1]["errors"], ["too_large"])
        self.assertFalse(attempts[1]["retry"])
        self.assertNotIn("raw", attempts[1])
        self.assertEqual(attempts[2]["detail"], "worker_timeout")
        self.assertTrue(attempts[2]["retry"])
        self.assertEqual(attempts[2]["call_id"], attempts[3]["call_id"])

    def test_commit_failure_rolls_back_all_claims_deliveries_and_issues(self):
        from psycopg.errors import CheckViolation
        from tests.fetcher.fixtures import ranking, reply

        instance = Instance("evocalrank_example", "evocalrank", True, "* * * * *", dict(issues=[1]), "digest")

        def collect():
            return run_instance(self.root, instance, config={}, transport=Mock(return_value=reply(ranking(1))))

        with patch.dict("os.environ", GLEANER_CHECKER_URL="https://checker.invalid"):
            # Force a late failure after all rows were written, before commit.
            self.db.execute("ALTER TABLE schedule_history ADD CONSTRAINT fault CHECK (status <> 'complete')")
            with self.assertRaises(CheckViolation):
                collect()
            for table in ("candidate", "exported_aid", "delivery", "evocalrank_issue"):
                self.assertIsNone(self.db.execute(f"SELECT 1 FROM {table}").fetchone(), table)
            self.assertEqual(self.db.execute("SELECT status FROM schedule_history").fetchone()["status"], "failed")
            self.db.execute("ALTER TABLE schedule_history DROP CONSTRAINT fault")
            self.assertEqual(collect()["locally_queued"], 2)

    def test_identity_is_bound_even_on_an_empty_response(self):
        run_instance(self.root, self.instance, config=self.config,
                     transport=Mock(return_value=page()), sleep=lambda _: None)
        for template, params in (("recent-keyword", dict(PARAMS, keyword="Replacement")),
                                 ("evocalrank", dict(issues=[1]))):
            changed = Instance("example", template, True, "*/5 * * * *", params, "digest")
            transport = Mock()
            with self.assertRaisesRegex(ValueError, "already bound"):
                run_instance(self.root, changed, config=self.config, transport=transport)
            transport.assert_not_called()

    def test_two_runtime_roots_cannot_manage_the_same_locks(self):
        self.run_sample()
        with self.assertRaisesRegex(ValueError, "original Fetcher root"):
            run_instance(self.root / "other", self.instance, config=self.config, transport=Mock())

    def test_enabling_delivery_during_discovery_cannot_silently_consume_aids(self):
        from gleaner.fetcher.database import bind_runtime

        def send(*args):
            bind_runtime(self.db, self.root, "https://checker.invalid")
            return page((1, 12))

        with self.assertRaisesRegex(ValueError, "enabled during discovery"):
            run_instance(self.root, self.instance, transport=send, config=self.config, sleep=lambda _: None)
        self.assertIsNone(self.db.execute("SELECT 1 FROM exported_aid").fetchone())
        with patch.dict("os.environ", GLEANER_CHECKER_URL="https://checker.invalid"):
            self.assertEqual(self.run_sample()["locally_queued"], 2)

    def test_raw_log_failure_has_no_effect_on_delivery_or_queries(self):
        (self.root / "logs").touch()
        with self.assertLogs("gleaner.fetcher.execution.pages", "WARNING"):
            result = self.run_sample()
        self.assertEqual(result["locally_queued"], 2)
        self.assertEqual(History(self.root).show(result["run_id"])["candidates"], 2)
        self.assertEqual(len(History(self.root).trace(1)), 1)

    def test_overlapping_process_has_an_independent_skipped_record(self):
        with instance_lock(self.root / "locks" / "example"):
            skipped = self.run_sample()
            self.assertEqual(skipped["status"], "skipped")
            self.assertIsNone(skipped["candidates"])
        self.assertEqual(self.run_sample()["locally_queued"], 2)

    def test_no_response_is_distinct_from_an_empty_sample(self):
        failure = run_instance(self.root, self.instance, transport=Mock(return_value=(412, b"")),
                               config=self.config, sleep=lambda _: None)
        empty = run_instance(self.root, self.instance, transport=Mock(return_value=page()),
                             config=self.config, sleep=lambda _: None)
        self.assertEqual((failure["status"], failure["error"]), ("failed", "http_412"))
        self.assertIsNone(failure["candidates"])
        self.assertTrue(all(w["unique_count"] is None for w in failure["windows"]))
        self.assertTrue(all(w["unique_count"] == 0 for w in empty["windows"]))
        self.assertEqual((empty["status"], empty["candidates"]), ("complete", 0))

    def test_scheduler_reservation_cannot_be_claimed_by_another_mid(self):
        first, second = [Instance(f"recent-uploader_{mid}", "recent-uploader", True, "* * * * *",
                                  dict(mid=mid), "digest") for mid in ("1", "2")]
        run_id = uuid.uuid4().hex
        history = History(self.root)
        bind_instance(self.db, first)
        history.plan([(first.instance_id, END - 1)])
        history.start(first.instance_id, run_id, END, END - 1)
        transport = Mock(return_value=archive(post(7)))
        with self.assertRaisesRegex(ValueError, "reservation"):
            run_instance(self.root, second, END - 1, config=self.config, transport=transport, run_id=run_id)
        transport.assert_not_called()
        self.assertEqual(history.show(run_id)["status"], "running")
        run = run_instance(self.root, first, END - 1, config=self.config, transport=transport, run_id=run_id)
        self.assertEqual((run["run_id"], run["instance_id"], run["locally_queued"]), (run_id, first.instance_id, 1))
        self.assertEqual(len(history.history(None, END - 1, END + 1)), 1)

    def test_uploader_page_limit_is_partial_without_a_failed_request(self):
        instance = Instance("recent-uploader_1", "recent-uploader", True, "*/10 * * * *",
                            dict(mid="1", pages=1), "digest")
        replies = [archive(post(1), post(2), total=3)]
        result = run_instance(self.root, instance, config=self.config, transport=Mock(side_effect=replies),
                              sleep=lambda _: None)
        self.assertEqual(result["status"], "partial")
        self.assertEqual((result["requests"], result["failed_attempts"]), (1, 0))
        self.assertEqual(result["locally_queued"], 2)
        self.assertEqual(result["error"], "uploader page limit reached")
        self.assertEqual(result["windows"][0]["error"], result["error"])
        self.assertEqual([w["status"] for w in result["windows"]], ["partial"])
        self.assertEqual([w["stop_reason"] for w in result["windows"]], ["page_limit"])

    def test_deadline_preserves_completed_windows_and_counts_only_sends(self):
        config = self.root / "api.json"
        config.write_text(json.dumps(self.config))
        transport = Mock(return_value=page((1, 12)))
        with patch.dict("os.environ", GLEANER_BILIBILI_CONFIG=str(config)):
            result = run_instance(self.root, self.instance, END - 1, deadline=END + 1, transport=transport)
        self.assertEqual(transport.call_count, 1)
        self.assertEqual(result["status"], "partial")
        self.assertEqual([w["status"] for w in result["windows"]], ["complete", "failed", "failed"])
        self.assertEqual([w["attempts"] for w in result["windows"]], [1, 0, 0])
        self.assertEqual(result["windows"][0]["end"], END - 1)
        self.assertEqual((result["requests"], result["failed_attempts"]), (1, 0))
        self.assertEqual(result["locally_queued"], 1)
        self.assertEqual(result["error"], "deadline")

    @unittest.skipUnless(find_spec("yaml") and find_spec("croniter"), "requires the fetcher extra")
    def test_template_and_description_register_one_stable_id(self):
        folder = self.root / "bundle"
        folder.mkdir()
        name = "recent-keyword_example-song"
        config = dict(template="recent-keyword", schedule="*/5 * * * *", params=PARAMS)
        path = folder / f"{name}.yaml"
        path.write_text(json.dumps(config))
        authors = "recent-uploader_active-01"
        (folder / f"{authors}.yml").write_text(json.dumps(
            dict(template="recent-uploader", schedule="*/10 * * * *", params=dict(mids=[1]))))
        registered = load_registry(folder)
        self.assertEqual(set(registered), {name, "recent-uploader_1"})
        self.instance = registered[name]
        first = self.run_sample()
        self.assertEqual(first["instance_id"], name)
        self.assertEqual(len(candidate_rows(first["run_id"], queued=True)), 2)
        path.write_text(json.dumps(dict(config, schedule="*/15 * * * *")))
        self.instance = load_registry(folder)[name]
        self.assertEqual(self.run_sample()["locally_queued"], 0)
        self.assertEqual(len(History(self.root).history(name, END, END + 1)), 2)

    @unittest.skipUnless(find_spec("yaml") and find_spec("croniter"), "requires the fetcher extra")
    def test_template_prefix_and_kebab_description_are_checked(self):
        folder = self.root / "bundle"
        folder.mkdir()
        config = dict(template="recent-keyword", schedule="*/5 * * * *", params=PARAMS)
        for name in ("recent-uploader_sample", "recent-keyword_", "recent-keyword_two_words",
                     "recent-keyword_-sample", "recent-keyword_sample-", "recent-keyword_a--b",
                     "recent-keyword_Sample", "recent-keyword_" + "a" * 50):
            with self.subTest(name=name):
                path = folder / f"{name}.yaml"
                path.write_text(json.dumps(config))
                with self.assertRaisesRegex(ValueError, "instance ID|lowercase name"):
                    load_registry(folder)
                path.unlink()

    @unittest.skipUnless(find_spec("yaml") and find_spec("croniter"), "requires the fetcher extra")
    def test_duplicate_registration_across_file_extensions_is_rejected(self):
        folder = self.root / "bundle"
        folder.mkdir()
        config = dict(template="recent-keyword", schedule="*/5 * * * *", params=PARAMS)
        (folder / "alpha.yaml").write_text(json.dumps(config))
        (folder / "alpha.yml").write_text(json.dumps(config))
        with self.assertRaisesRegex(ValueError, "duplicate"):
            load_registry(folder)
