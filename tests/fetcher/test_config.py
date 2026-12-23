import json
import os
import tempfile
import unittest
from importlib.util import find_spec
from pathlib import Path
from unittest.mock import patch

from gleaner.fetcher.cli import execute, main, parser
from gleaner.fetcher.config import Instance, instances, load_registry
from gleaner.fetcher.scheduling.scheduler import Scheduler
from gleaner.util import canonical_json, sha256_bytes
from tests.fetcher.database import setup_database


KEYWORD = dict(keyword="Example song", lookback_hours=[1])
SCHEDULE = "* * * * *"


class InstanceTest(unittest.TestCase):
    def test_identity_and_timeout_defaults(self):
        keyword = Instance("alpha", "recent-keyword", True, SCHEDULE, KEYWORD, "digest")
        author = Instance("recent-uploader_1", "recent-uploader", True, SCHEDULE, {"mid": "1"}, "digest")
        self.assertEqual(keyword.timeout_seconds, 240)
        self.assertEqual(author.timeout_seconds, 540)
        with self.assertRaisesRegex(ValueError, "canonical MID"):
            Instance("recent-uploader_2", "recent-uploader", True, SCHEDULE, {"mid": "1"}, "digest")


@unittest.skipUnless(find_spec("yaml") and find_spec("croniter"), "requires the fetcher extra")
class ConfigTest(unittest.TestCase):
    def test_bundled_example_is_disabled_by_default(self):
        registered = instances()
        name = "recent-keyword_example-song"
        example = registered[name]
        self.assertFalse(example.enabled)
        self.assertEqual(example.schedule, "*/10 * * * *")
        self.assertEqual(example.params, dict(keyword="Example song", lookback_hours=[24, 1]))

    def test_registry_commands_need_no_runtime(self):
        with patch.dict(os.environ, clear=True), patch("builtins.print") as output:
            for command in ("validate", "list"):
                self.assertEqual(main([command]), 0)
                rows = json.loads(output.call_args.args[0])
                self.assertEqual({row["instance_id"] for row in rows}, set(instances()))
            for args in (["run", "example"], ["start"], ["history"]):
                self.assertEqual(main(args), 2)
                self.assertIn("GLEANER_FETCHER_ROOT", output.call_args.args[0])

    def load(self, **overrides):
        config = dict(template="recent-keyword", schedule=SCHEDULE, params=KEYWORD)
        config.update(overrides)
        data = json.dumps(config).encode("utf-8")
        with tempfile.TemporaryDirectory() as directory:
            (Path(directory) / "example.yaml").write_bytes(data)
            instance, = load_registry(Path(directory)).values()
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
        self.root = Path(directory.name) / "runtime"
        self.folder = Path(directory.name) / "bundle"
        self.folder.mkdir()
        (self.folder / "excluded_mids.txt").touch()
        registry = patch("gleaner.fetcher.config.BUNDLED", self.folder)
        registry.start()
        self.addCleanup(registry.stop)
        self.cli = parser("tdd-gl")

    def group(self, name, mids, enabled=True):
        data = dict(template="recent-uploader", params=dict(mids=mids), enabled=enabled, schedule=SCHEDULE)
        (self.folder / f"{name}.yaml").write_text(json.dumps(data))

    def validate_bundled(self):
        return execute(self.root, self.cli.parse_args(["validate"]))

    def test_legacy_registries_cannot_replace_the_bundle_or_start_discovery(self):
        self.group("authors", [12])
        for name in ("fetchers", "instances"):
            root = self.root / name / "fetcher"
            folder = root / name
            folder.mkdir(parents=True)
            (folder / "other.yaml").write_text("invalid")
            rows = execute(root, self.cli.parse_args(["list"]))
            self.assertEqual([row["instance_id"] for row in rows], ["recent-uploader_12"])
            for args in (["start"], ["run", "recent-uploader_12"]):
                with self.subTest(name=name, args=args), self.assertRaisesRegex(ValueError, "registry"):
                    execute(root, self.cli.parse_args(args))
            self.assertEqual(list(root.iterdir()), [folder])

    def test_bundled_registry_reserves_expanded_ids_even_when_disabled(self):
        self.group("alpha", [12, 34])
        self.group("beta", ["0012"], enabled=False)
        with self.assertRaisesRegex(ValueError, r"recent-uploader_12.*alpha\.yaml.*beta\.yaml"):
            self.validate_bundled()
        self.group("beta", [56], enabled=False)
        self.assertEqual([row["instance_id"] for row in self.validate_bundled()],
                         ["recent-uploader_12", "recent-uploader_34", "recent-uploader_56"])

    def test_bundled_keyword_cannot_be_registered_again_under_another_id(self):
        config = dict(template="recent-keyword", params=KEYWORD, schedule=SCHEDULE)
        (self.folder / "alpha.yaml").write_text(json.dumps(config))
        config.update(schedule="0 * * * *", params=dict(KEYWORD, lookback_hours=[24]))
        (self.folder / "beta.yml").write_text(json.dumps(config))
        with self.assertRaisesRegex(ValueError, r"duplicate keyword.*alpha\.yaml.*beta\.yml"):
            self.validate_bundled()

    def test_bundled_ranking_is_one_instance_across_issues(self):
        config = dict(template="evocalrank", params={"issues": [1, 2]}, schedule=SCHEDULE)
        (self.folder / "alpha.yaml").write_text(json.dumps(config))
        self.assertEqual(self.validate_bundled()[0]["instance_id"], "alpha")
        config.update(params={"issues": [3]}, enabled=False)
        (self.folder / "beta.yml").write_text(json.dumps(config))
        with self.assertRaisesRegex(ValueError, r"duplicate evocalrank.*alpha\.yaml.*beta\.yml"):
            self.validate_bundled()

    def test_duplicate_yaml_keys_cannot_hide_an_earlier_declaration(self):
        path = self.folder / "alpha.yaml"
        for params in ("params: {mids: [1]}\nparams: {mids: [2]}", "params:\n  mids: [1]\n  mids: [2]"):
            with self.subTest(params=params):
                path.write_text(f'template: recent-uploader\nschedule: "{SCHEDULE}"\n{params}\n')
                with self.assertRaisesRegex(ValueError, r"alpha\.yaml.*duplicate YAML key"):
                    self.validate_bundled()

    def test_one_entry_per_id_across_files(self):
        self.group("alpha", [12, 34])
        self.group("beta", ["0056"], enabled=False)
        rows = execute(self.root, self.cli.parse_args(["list"]))
        self.assertEqual([row["instance_id"] for row in rows],
                         ["recent-uploader_12", "recent-uploader_34", "recent-uploader_56"])
        self.assertEqual([row["params"] for row in rows], [{"mid": str(n)} for n in (12, 34, 56)])
        self.assertEqual([row["config_file"] for row in rows], ["alpha.yaml", "alpha.yaml", "beta.yaml"])
        self.assertFalse({"source", "fetcher_id", "runner_id"}.intersection(rows[0]))
        self.assertIsNone(rows[-1]["next_scheduled_at"])
        selected, = execute(self.root, self.cli.parse_args(["validate", "recent-uploader_12"]))
        self.assertEqual(selected["params"], {"mid": "12"})
        self.assertEqual(selected["instance_id"], "recent-uploader_12")
        self.assertEqual(selected["config_file"], "alpha.yaml")
        self.group("beta", ["0012"], enabled=False)
        with self.assertRaisesRegex(ValueError, "recent-uploader_12.*alpha.*beta"):
            execute(self.root, self.cli.parse_args(["validate", "recent-uploader_12"]))
        with self.assertRaisesRegex(ValueError, "duplicate"):
            Scheduler(self.root, 120)

    def test_duplicate_mid_inside_one_batch_is_rejected(self):
        self.group("authors", [12, "0012"])
        with self.assertRaisesRegex(ValueError, "duplicate instance ID recent-uploader_12"):
            instances()

    def test_yaml_integers_never_redirect_a_request_to_another_mid(self):
        path = self.folder / "authors.yaml"
        header = "template: recent-uploader\nschedule: {interval: 1h}\nparams:\n  mids: "
        path.write_text(header + "[0012, 12]")
        with self.assertRaisesRegex(ValueError, "duplicate instance ID recent-uploader_12"):
            instances()
        for value in ("1:12", "0x12"):
            path.write_text(header + f"[{value}]")
            with self.subTest(value=value), self.assertRaisesRegex(ValueError, "decimal"):
                instances()

    def test_stable_keyword_ids_do_not_depend_on_batch_name_or_order(self):
        entries = {"demo-song": "Demo song", "another": "Another"}
        path = self.folder / "first.yaml"
        data = dict(template="recent-keyword", schedule={"interval": "1h"},
                    params=dict(keywords=entries, lookback_hours=[24, 1]))
        path.write_text(json.dumps(data))
        batch = instances()
        self.assertEqual(list(batch), ["recent-keyword_demo-song", "recent-keyword_another"])
        self.assertEqual(batch["recent-keyword_demo-song"].params, dict(keyword="Demo song", lookback_hours=[24, 1]))
        data["params"]["keywords"] = dict(reversed(list(entries.items())))
        path.rename(self.folder / "second.yaml")
        (self.folder / "second.yaml").write_text(json.dumps(data))
        self.assertEqual(set(instances()), set(batch))
        (self.folder / "recent-keyword_demo-song.yaml").write_text(json.dumps(
            dict(template="recent-keyword", schedule=SCHEDULE, params=KEYWORD)))
        with self.assertRaisesRegex(ValueError, "duplicate instance ID"):
            instances()

    def test_bad_batch_and_schedule_forms_are_rejected(self):
        path = self.folder / "demo.yaml"
        for params in ({"keywords": []}, {"keywords": {}}, {"keywords": {"bad_id": "Example"}},
                       {"keyword": "Example", "keywords": {"sample": "Other"}}):
            path.write_text(json.dumps(dict(template="recent-keyword", schedule=SCHEDULE,
                                            params=dict(params, lookback_hours=[1]))))
            with self.subTest(params=params), self.assertRaises(ValueError):
                instances()
        for schedule in ({}, {"cron": "bad"}, {"interval": "0m"}, {"interval": 60},
                         {"interval": "1h", "cron": SCHEDULE}, {"cron": "1h"}, "1h",
                         "R * * * *", "r(1-30)/2 * * * *", "0 0 31 2 *"):
            path.write_text(json.dumps(dict(template="recent-keyword", schedule=schedule, params=KEYWORD)))
            with self.subTest(schedule=schedule), self.assertRaises(ValueError):
                instances()

    def test_calendar_names_are_not_random_fields(self):
        self.group("alpha", [12])
        path = self.folder / "alpha.yaml"
        path.write_text(path.read_text().replace(SCHEDULE, "0 0 * MAR FRI"))
        self.assertEqual(instances()["recent-uploader_12"].schedule, "0 0 * MAR FRI")

    def test_old_runtime_cannot_silently_lose_existing_claims(self):
        self.root.mkdir()
        (self.root / "schedule-history.sqlite").touch()
        for args in (["start"], ["run", "example"]):
            with self.assertRaisesRegex(ValueError, "legacy SQLite"):
                execute(self.root, self.cli.parse_args(args))

    def test_scheduled_child_does_not_expand_a_batch_again(self):
        setup_database(self)
        self.group("alpha", [12, 34])
        with patch("gleaner.fetcher.scheduling.scheduler.Popen") as spawn, patch("time.time", return_value=120):
            Scheduler(self.root, 120).tick()
        self.assertEqual(spawn.call_count, 2)
        (self.folder / "other.yaml").write_text("invalid")
        for call, mid in zip(spawn.call_args_list, ("12", "34")):
            args = self.cli.parse_args(call.args[0][5:])
            self.assertEqual(args.id, f"recent-uploader_{mid}")
            with patch.dict(os.environ, call.kwargs["env"]), \
                    patch.object(Path, "iterdir", side_effect=AssertionError("registry scan")), \
                    patch("gleaner.fetcher.config._definition", side_effect=AssertionError("YAML read")), \
                    patch("gleaner.fetcher.cli.run_instance", return_value={"status": "complete"}) as run:
                execute(self.root, args)
            self.assertEqual(run.call_args.args[1].params, {"mid": mid})
        with self.assertRaisesRegex(ValueError, "instance ID"):
            instances("../alpha")
