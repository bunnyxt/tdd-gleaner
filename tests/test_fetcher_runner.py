import json
import tempfile
import unittest
from importlib.util import find_spec
from pathlib import Path
from unittest.mock import Mock, patch

from gleaner.discovery_runtime import runtime
from gleaner.fetcher.config import Instance, instances
from gleaner.fetcher.history import History
from gleaner.fetcher.runner import run_instance
from gleaner.fetcher.schedule import make_plan, trial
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
        self.assertEqual(item["metadata"]["fetcher_id"], self.instance.name)
        self.assertEqual(len(item["metadata"]["origins"]), 2)
        self.assertEqual(self.run_sample()["locally_queued"], 0)
        self.assertEqual(len(history.trace(1)), 2)

    def test_recover_after_state_commit_before_publication(self):
        with patch.object(Path, "rename", side_effect=OSError("interrupted")):
            with self.assertRaisesRegex(OSError, "interrupted"):
                self.run_sample()
        self.assertEqual(self.run_sample()["locally_queued"], 0)
        self.assertEqual(sorted(hit["locally_queued"] for hit in History(self.root).trace(1)),
                         [False, True])

    def test_overlapping_process_has_an_independent_skipped_record(self):
        with runtime(self.root / "data", dict(fetcher_id="example", template="recent-keyword")):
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

    def test_uploader_page_limit_is_partial_without_a_failed_request(self):
        instance = Instance("authors", "recent-uploader", True, "*/10 * * * *",
                            dict(mids=[1, 2], pages=1), "digest")
        replies = [archive(post(1), post(2), total=3), archive(post(4))]
        result = run_instance(self.root, instance, config=self.config, transport=Mock(side_effect=replies),
                              sleep=lambda _: None)
        self.assertEqual(result["status"], "partial")
        self.assertEqual((result["requests"], result["failed_attempts"]), (2, 0))
        self.assertEqual(result["locally_queued"], 3)
        self.assertEqual(result["error"], "uploader page limit reached")
        self.assertEqual(result["windows"][0]["error"], result["error"])
        self.assertIsNone(result["windows"][0]["baseline"])
        self.assertTrue(result["windows"][1]["baseline"])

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
        folder = self.root / "fetchers"
        folder.mkdir()
        name = "recent-keyword_example-song"
        config = dict(template="recent-keyword", schedule="*/5 * * * *", params=PARAMS)
        path = folder / f"{name}.yaml"
        path.write_text(json.dumps(config))
        authors = "recent-uploader_active-01"
        (folder / f"{authors}.yml").write_text(json.dumps(
            dict(template="recent-uploader", schedule="*/10 * * * *", params=dict(mids=[1]))))
        registered = instances(self.root)
        self.assertEqual(set(registered), {name, authors})
        self.assertEqual(make_plan(registered, 3600, 1, "UTC")["slots"][:2],
                         [(name, 3600), (authors, 3600)])
        self.instance = registered[name]
        first = self.run_sample()
        self.assertEqual(first["fetcher_id"], name)
        self.assertTrue((self.root / "data" / name / "state.sqlite").is_file())
        path.write_text(json.dumps(dict(config, schedule="*/15 * * * *")))
        self.instance = instances(self.root, name)[name]
        self.assertEqual(self.run_sample()["locally_queued"], 0)
        self.assertEqual(len(History(self.root).history(name, END, END + 1)), 2)

    @unittest.skipUnless(find_spec("yaml") and find_spec("croniter"), "requires the fetcher extra")
    def test_template_prefix_and_kebab_description_are_checked(self):
        folder = self.root / "fetchers"
        folder.mkdir()
        config = dict(template="recent-keyword", schedule="*/5 * * * *", params=PARAMS)
        for name in ("recent-uploader_sample", "recent-keyword_", "recent-keyword_two_words",
                     "recent-keyword_-sample", "recent-keyword_sample-", "recent-keyword_a--b",
                     "recent-keyword_Sample", "recent-keyword_" + "a" * 50):
            with self.subTest(name=name):
                (folder / f"{name}.yaml").write_text(json.dumps(config))
                with self.assertRaisesRegex(ValueError, "instance ID"):
                    instances(self.root, name)

    def test_trial_records_launch_and_early_exit_failures_without_losing_other_slots(self):
        names = ["alpha", "beta"]
        plan = dict(start=END, end=END + 60, slots=[[name, END] for name in names],
                    instances={name: {"config_sha256": "digest"} for name in names})
        (self.root / "plan.json").write_text(json.dumps(plan))
        child = Mock(returncode=2)
        child.wait.return_value = 2
        with patch("gleaner.fetcher.schedule.wait_until"), \
                patch("subprocess.Popen", side_effect=[OSError("launch failed"), child]) as spawn:
            trial(self.root)
            trial(self.root)
        self.assertEqual(spawn.call_count, 2)
        rows = History(self.root).history(None, END, END + 61)
        self.assertEqual({r["fetcher_id"]: r["status"] for r in rows}, {"alpha": "failed", "beta": "failed"})

    @unittest.skipUnless(find_spec("yaml") and find_spec("croniter"), "requires the fetcher extra")
    def test_file_registration_and_finite_cron_plan(self):
        folder = self.root / "fetchers"
        folder.mkdir()
        config = dict(template="recent-keyword", schedule="*/5 * * * *", params=PARAMS)
        (folder / "alpha.yaml").write_text(json.dumps(config))
        (folder / "beta.yml").write_text(json.dumps(dict(config, schedule="1 * * * *")))
        (folder / "idle.yaml").write_text(json.dumps(dict(config, enabled=False)))
        plan = make_plan(instances(self.root), 3600, 1, "UTC")
        self.assertEqual(len(plan["slots"]), 13)
        self.assertEqual(plan["slots"][:2], [("alpha", 3600), ("beta", 3660)])
        self.assertEqual(plan["slots"][-1], ("alpha", 6900))
        (self.root / "plan.json").write_text(json.dumps(plan))
        with patch("subprocess.Popen") as spawn:
            trial(self.root)
            spawn.assert_not_called()
        self.assertEqual(History(self.root).status(None, 3600, END)["totals"]["missing"], 13)
        (folder / "alpha.yml").write_text(json.dumps(config))
        with self.assertRaisesRegex(ValueError, "duplicate"):
            instances(self.root)
