import json
import tempfile
import unittest
import uuid
from importlib.util import find_spec
from pathlib import Path
from unittest.mock import Mock, patch

from gleaner.fetcher.config import Instance, instances
from gleaner.fetcher.execution.runner import run_instance, write_checksums
from gleaner.fetcher.execution.runtime import runtime
from gleaner.fetcher.scheduling.history import History
from gleaner.util import sha256_file
from tests.test_recent_keyword import END, PARAMS, page
from tests.test_recent_uploader import archive, post


class RunnerTest(unittest.TestCase):
    def setUp(self):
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

    def test_partial_batch_is_sealed_and_replay_does_not_duplicate(self):
        first = self.run_sample()
        self.assertEqual(first["status"], "partial")
        self.assertEqual((first["requests"], first["failed_attempts"]), (6, 4))
        self.assertNotIn("example.invalid", json.dumps(first))
        self.assertEqual((first["locally_queued"], first["submitted"]), (2, 0))
        history = History(self.root)
        directory = self.root / history.show(first["run_id"])["directory"]
        for row in (directory / "CHECKSUMS.sha256").read_text().splitlines():
            digest, path = row.split("  ")
            self.assertEqual(sha256_file(directory / path), digest)
        item = json.loads((directory / "outbox.jsonl").read_text().splitlines()[0])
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
        directory = self.root / History(self.root).show(result["run_id"])["directory"]
        attempts = json.loads((directory / "manifest.json").read_text())["attempts"]
        self.assertEqual(attempts[1]["detail"], "worker_response_too_large")
        self.assertEqual(attempts[1]["errors"], ["too_large"])
        self.assertFalse(attempts[1]["retry"])
        self.assertNotIn("raw", attempts[1])
        self.assertEqual(attempts[2]["detail"], "worker_timeout")
        self.assertTrue(attempts[2]["retry"])
        self.assertEqual(attempts[2]["call_id"], attempts[3]["call_id"])

    def test_recover_after_state_commit_before_publication(self):
        with patch.object(Path, "rename", side_effect=OSError("interrupted")):
            with self.assertRaisesRegex(OSError, "interrupted"):
                self.run_sample()
        self.assertEqual(self.run_sample()["locally_queued"], 0)
        self.assertEqual(sorted(hit["locally_queued"] for hit in History(self.root).trace(1)),
                         [False, True])

    def test_recovery_preserves_legacy_single_instance_archive_bytes_and_claims(self):
        with patch.object(Path, "rename", side_effect=OSError("interrupted")):
            with self.assertRaisesRegex(OSError, "interrupted"):
                self.run_sample()

        # Recreate the previous single-instance format before restart.
        home = self.root / "data" / self.instance.instance_id
        staging, = (home / "runs").glob("*/.*")
        for path in (home / "identity.json", staging / "manifest.json",
                     staging / "candidates.jsonl", staging / "outbox.jsonl"):
            path.write_text(path.read_text().replace('"instance_id":', '"fetcher_id":'))
        write_checksums(staging)
        expected = {p.relative_to(staging): sha256_file(p) for p in staging.rglob("*") if p.is_file()}

        result = self.run_sample()
        self.assertEqual((result["status"], result["locally_queued"]), ("partial", 0))
        history = History(self.root)
        old = history.show(staging.name[1:])
        self.assertEqual(old["instance_id"], self.instance.instance_id)
        directory = self.root / old["directory"]
        self.assertEqual({p.relative_to(directory): sha256_file(p) for p in directory.rglob("*") if p.is_file()},
                         expected)
        self.assertCountEqual([(hit["instance_id"], hit["locally_queued"]) for hit in history.trace(1)],
                              [(self.instance.instance_id, True), (self.instance.instance_id, False)])

    def test_previous_identity_binding_keeps_keyword_exports(self):
        first = self.run_sample()
        self.assertEqual(first["locally_queued"], 2)
        identity = self.root / "data" / self.instance.instance_id / "identity.json"
        self.assertEqual(json.loads(identity.read_text()), dict(
            instance_id=self.instance.instance_id, template=self.instance.template))
        for key in ("fetcher_id", "runner_id"):
            with self.subTest(key=key):
                legacy = json.dumps({key: self.instance.instance_id, "template": self.instance.template})
                identity.write_text(legacy)
                replay = self.run_sample()
                self.assertEqual((replay["status"], replay["candidates"], replay["locally_queued"]), ("partial", 2, 0))
                self.assertEqual(identity.read_text(), legacy)
                with self.assertRaisesRegex(ValueError, "different template"):
                    other = dict(instance_id=self.instance.instance_id, template="evocalrank")
                    with runtime(self.root / "data", other):
                        self.fail("rebound a keyword instance to a ranking")

    def test_overlapping_process_has_an_independent_skipped_record(self):
        with runtime(self.root / "data", dict(instance_id="example", template="recent-keyword")):
            skipped = self.run_sample()
            self.assertEqual(skipped["status"], "skipped")
            self.assertIsNone(skipped["candidates"])
        self.assertEqual(self.run_sample()["locally_queued"], 2)

    def test_no_response_is_distinct_from_an_empty_sample(self):
        failure = run_instance(self.root, self.instance, transport=Mock(return_value=(412, b"")),
                               config=self.config, sleep=lambda _: None)
        empty = run_instance(self.root, self.instance, transport=Mock(return_value=page()),
                             config=self.config, sleep=lambda _: None)
        self.assertEqual((failure["status"], failure["candidates"]), ("failed", None))
        self.assertEqual((empty["status"], empty["candidates"]), ("complete", 0))

    def test_scheduler_reservation_cannot_be_claimed_by_another_mid(self):
        first, second = [Instance(f"recent-uploader_{mid}", "recent-uploader", True, "* * * * *",
                                  dict(mid=mid), "digest") for mid in ("1", "2")]
        run_id = uuid.uuid4().hex
        history = History(self.root)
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
        self.assertEqual([w["attempts"] for w in result["windows"]], [1, 0, 0])
        self.assertEqual(result["windows"][0]["end"], END - 1)
        self.assertEqual((result["requests"], result["failed_attempts"]), (1, 0))
        self.assertEqual(result["locally_queued"], 1)
        self.assertEqual(result["error"], "deadline")

    @unittest.skipUnless(find_spec("yaml") and find_spec("croniter"), "requires the fetcher extra")
    def test_template_and_description_register_one_stable_id(self):
        folder = self.root / "instances"
        folder.mkdir()
        name = "recent-keyword_example-song"
        config = dict(template="recent-keyword", schedule="*/5 * * * *", params=PARAMS)
        path = folder / f"{name}.yaml"
        path.write_text(json.dumps(config))
        authors = "recent-uploader_active-01"
        (folder / f"{authors}.yml").write_text(json.dumps(
            dict(template="recent-uploader", schedule="*/10 * * * *", params=dict(mids=[1]))))
        registered = instances(self.root)
        self.assertEqual(set(registered), {name, "recent-uploader_1"})
        self.instance = registered[name]
        first = self.run_sample()
        self.assertEqual(first["instance_id"], name)
        self.assertTrue((self.root / "data" / name / "state.sqlite").is_file())
        path.write_text(json.dumps(dict(config, schedule="*/15 * * * *")))
        self.instance = instances(self.root, name)[name]
        self.assertEqual(self.run_sample()["locally_queued"], 0)
        self.assertEqual(len(History(self.root).history(name, END, END + 1)), 2)

    @unittest.skipUnless(find_spec("yaml") and find_spec("croniter"), "requires the fetcher extra")
    def test_template_prefix_and_kebab_description_are_checked(self):
        folder = self.root / "instances"
        folder.mkdir()
        config = dict(template="recent-keyword", schedule="*/5 * * * *", params=PARAMS)
        for name in ("recent-uploader_sample", "recent-keyword_", "recent-keyword_two_words",
                     "recent-keyword_-sample", "recent-keyword_sample-", "recent-keyword_a--b",
                     "recent-keyword_Sample", "recent-keyword_" + "a" * 50):
            with self.subTest(name=name):
                path = folder / f"{name}.yaml"
                path.write_text(json.dumps(config))
                with self.assertRaisesRegex(ValueError, "instance ID|lowercase name"):
                    instances(self.root)
                path.unlink()

    @unittest.skipUnless(find_spec("yaml") and find_spec("croniter"), "requires the fetcher extra")
    def test_duplicate_registration_across_file_extensions_is_rejected(self):
        folder = self.root / "instances"
        folder.mkdir()
        config = dict(template="recent-keyword", schedule="*/5 * * * *", params=PARAMS)
        (folder / "alpha.yaml").write_text(json.dumps(config))
        (folder / "alpha.yml").write_text(json.dumps(config))
        with self.assertRaisesRegex(ValueError, "duplicate"):
            instances(self.root)
