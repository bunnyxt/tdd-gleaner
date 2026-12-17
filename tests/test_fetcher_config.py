import json
import tempfile
import unittest
from importlib.util import find_spec
from pathlib import Path
from unittest.mock import patch

from gleaner.fetcher.cli import execute, parser
from gleaner.fetcher.config import Fetcher, Instance, Runner, instances, read_instance
from gleaner.fetcher.scheduling.scheduler import Scheduler
from gleaner.util import canonical_json, sha256_bytes


KEYWORD = dict(keyword="Example song", lookback_hours=[1])
SCHEDULE = "* * * * *"


class InstanceTest(unittest.TestCase):
    def test_six_argument_constructor_uses_template_defaults(self):
        keyword = Instance("alpha", "recent-keyword", True, SCHEDULE, KEYWORD, "digest")
        authors = Instance("beta", "recent-uploader", True, SCHEDULE, {"mids": [1]}, "digest")
        self.assertEqual(keyword.timeout_seconds, 240)
        self.assertEqual(authors.timeout_seconds, 540)

    def test_uploaders_keep_their_fetcher_ids_when_reassigned(self):
        params = dict(mids=["0012", 34], pages=3, lookback_hours=6)
        group = Instance("authors", "recent-uploader", True, SCHEDULE, params, "digest")
        self.assertIsInstance(group, Runner)
        self.assertEqual(group.runner_id, group.name)
        first, second = group.fetchers
        self.assertEqual(first, Fetcher("recent-uploader_12", group.template, dict(params, mids=["12"])))
        self.assertEqual(second.build().mids, ["34"])
        self.assertEqual(group.params["mids"], ["0012", 34])
        moved = Runner("another", group.template, True, "0 * * * *", {"mids": [12]}, "digest")
        self.assertEqual(moved.fetchers[0].fetcher_id, first.fetcher_id)

    def test_other_templates_keep_the_runner_id_as_their_only_fetcher(self):
        for template, params in (("recent-keyword", KEYWORD), ("evocalrank", {"issues": [1, 2]})):
            runner = Runner("example", template, True, SCHEDULE, params, "digest")
            self.assertEqual(runner.fetchers, (Fetcher("example", template, params),))
            self.assertIsInstance(runner.fetchers[0].build(), type(runner.build()))


@unittest.skipUnless(find_spec("yaml") and find_spec("croniter"), "requires the fetcher extra")
class ConfigTest(unittest.TestCase):
    def test_bundled_example_is_disabled_by_default(self):
        with tempfile.TemporaryDirectory() as directory:
            registered = instances(Path(directory))
        name = "recent-keyword_example-song"
        example = registered[name]
        self.assertFalse(example.enabled)
        self.assertEqual(example.schedule, "*/10 * * * *")
        self.assertEqual(example.params, dict(keyword="Example song", lookback_hours=[24, 1]))

    def test_local_registry_replaces_bundled_examples_even_when_empty(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            folder = root / "fetchers"
            folder.mkdir()
            with self.assertRaisesRegex(ValueError, "no matching fetcher"):
                instances(root)
            config = dict(template="recent-keyword", schedule=SCHEDULE, params=KEYWORD)
            (folder / "alpha.yml").write_text(json.dumps(config))
            self.assertEqual(set(instances(root)), {"alpha"})
            with self.assertRaisesRegex(ValueError, "no matching fetcher"):
                instances(root, "recent-keyword_example-song")

    def load(self, **overrides):
        config = dict(template="recent-keyword", schedule=SCHEDULE, params=KEYWORD)
        config.update(overrides)
        data = json.dumps(config).encode("utf-8")
        with patch.object(Path, "read_bytes", return_value=data):
            instance = read_instance(Path("example.yaml"))
        self.assertEqual(instance.digest, sha256_bytes(data))
        return instance

    def test_timeout_can_exceed_the_cron_interval(self):
        self.assertEqual(self.load().timeout_seconds, 240)
        self.assertEqual(self.load(template="recent-uploader", params={"mids": [1]}).timeout_seconds, 540)
        self.assertEqual(self.load(timeout_seconds=900).timeout_seconds, 900)
        for value in (True, False, None, 0, -1, 1.5, "30"):
            with self.subTest(value=value), self.assertRaisesRegex(ValueError, "timeout_seconds"):
                self.load(timeout_seconds=value)

    def test_schedule_digest_covers_only_effective_scheduling_fields(self):
        original = self.load()
        settings = dict(template="recent-keyword", enabled=True, schedule=SCHEDULE, timeout_seconds=240)
        self.assertEqual(original.schedule_digest, sha256_bytes(canonical_json(settings).encode("utf-8")))
        for equivalent in (self.load(enabled=True, timeout_seconds=240),
                           self.load(params=dict(KEYWORD, lookback_hours=[24, 1]))):
            self.assertEqual(original.schedule_digest, equivalent.schedule_digest)
            self.assertNotEqual(original.digest, equivalent.digest)
        for changed in (self.load(enabled=False), self.load(schedule="*/2 * * * *"),
                        self.load(timeout_seconds=241),
                        self.load(template="recent-uploader", timeout_seconds=240, params={"mids": [1]})):
            self.assertNotEqual(original.schedule_digest, changed.schedule_digest)


@unittest.skipUnless(find_spec("yaml") and find_spec("croniter"), "requires the fetcher extra")
class RegistryTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.folder = self.root / "fetchers"
        self.folder.mkdir()
        self.cli = parser("tdd-gl")

    def group(self, name, mids, enabled=True):
        data = dict(template="recent-uploader", params=dict(mids=mids), enabled=enabled, schedule=SCHEDULE)
        (self.folder / f"{name}.yaml").write_text(json.dumps(data))

    def validate_bundled(self):
        with patch("gleaner.fetcher.config.BUNDLED", self.folder):
            return execute(self.root / "empty", self.cli.parse_args(["validate"]))

    def test_bundled_registry_reserves_expanded_ids_even_when_disabled(self):
        self.group("alpha", [12, 34])
        self.group("beta", ["0012"], enabled=False)
        with self.assertRaisesRegex(ValueError, r"recent-uploader_12.*alpha\.yaml.*beta\.yaml"):
            self.validate_bundled()
        self.group("beta", [56], enabled=False)
        self.assertEqual([row["fetcher_ids"] for row in self.validate_bundled()],
                         [["recent-uploader_12", "recent-uploader_34"], ["recent-uploader_56"]])

    def test_bundled_keyword_cannot_be_registered_again_under_another_id(self):
        config = dict(template="recent-keyword", params=KEYWORD, schedule=SCHEDULE)
        (self.folder / "alpha.yaml").write_text(json.dumps(config))
        config.update(schedule="0 * * * *", params=dict(KEYWORD, lookback_hours=[24]))
        (self.folder / "beta.yml").write_text(json.dumps(config))
        with self.assertRaisesRegex(ValueError, r"duplicate keyword.*alpha\.yaml.*beta\.yml"):
            self.validate_bundled()

    def test_bundled_ranking_is_one_fetcher_across_issues(self):
        config = dict(template="evocalrank", params={"issues": [1, 2]}, schedule=SCHEDULE)
        (self.folder / "alpha.yaml").write_text(json.dumps(config))
        self.assertEqual(self.validate_bundled()[0]["fetcher_ids"], ["alpha"])
        config.update(params={"issues": [3]}, enabled=False)
        (self.folder / "beta.yml").write_text(json.dumps(config))
        with self.assertRaisesRegex(ValueError, r"duplicate evocalrank.*alpha\.yaml.*beta\.yml"):
            self.validate_bundled()

    def test_duplicate_yaml_keys_cannot_hide_an_earlier_declaration(self):
        path = self.folder / "alpha.yaml"
        for params in ("params: {mids: [1]}\nparams: {mids: [2]}", "params:\n  mids: [1]\n  mids: [2]"):
            with self.subTest(params=params):
                path.write_text(f'template: recent-uploader\nschedule: "{SCHEDULE}"\n{params}\n')
                with self.assertRaisesRegex(ValueError, r"duplicate YAML key.*alpha\.yaml"):
                    self.validate_bundled()

    def test_only_enabled_runners_must_have_disjoint_uploader_lists(self):
        self.group("alpha", [12, 34])
        self.group("beta", ["0012"], enabled=False)
        rows = execute(self.root, self.cli.parse_args(["list"]))
        self.assertEqual([row["runner_id"] for row in rows], ["alpha", "beta"])
        self.assertEqual(rows[0]["name"], "alpha")
        self.assertEqual(rows[0]["params"]["mids"], [12, 34])
        self.assertEqual(rows[0]["fetcher_ids"], ["recent-uploader_12", "recent-uploader_34"])
        self.assertEqual(rows[1]["fetcher_ids"], ["recent-uploader_12"])
        self.assertEqual(execute(self.root, self.cli.parse_args(["validate", "alpha"])), rows[:1])
        self.group("beta", ["0012"])
        with self.assertRaisesRegex(ValueError, "recent-uploader_12.*alpha.*beta"):
            execute(self.root, self.cli.parse_args(["validate", "alpha"]))
        with self.assertRaisesRegex(ValueError, "duplicate"):
            Scheduler(self.root, 120)

    def test_numeric_uploader_runner_ids_are_reserved(self):
        self.group("recent-uploader_0012", [34], enabled=False)
        with self.assertRaisesRegex(ValueError, "reserved"):
            instances(self.root)

    def test_one_scheduled_child_reads_only_its_runner(self):
        self.group("alpha", [12, 34])
        with patch("gleaner.fetcher.scheduling.scheduler.Popen") as spawn, patch("time.time", return_value=120):
            Scheduler(self.root, 120).tick()
        spawn.assert_called_once()
        args = self.cli.parse_args(spawn.call_args.args[0][5:])
        self.assertEqual(args.id, "alpha")
        (self.folder / "other.yaml").write_text("invalid")
        with patch.object(Path, "iterdir", side_effect=AssertionError("registry scan")), \
                patch("gleaner.fetcher.cli.run_instance", return_value={"status": "complete"}) as run:
            execute(self.root, args)
        self.assertEqual(len(run.call_args.args[1].fetchers), 2)
        with self.assertRaisesRegex(ValueError, "instance ID"):
            instances(self.root, "../alpha")
