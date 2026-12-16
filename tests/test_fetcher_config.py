import json
import tempfile
import unittest
from importlib.util import find_spec
from pathlib import Path
from unittest.mock import patch

from gleaner.fetcher.config import Instance, instances, read_instance
from gleaner.util import canonical_json, sha256_bytes


KEYWORD = dict(keyword="Example song", lookback_hours=[1])
SCHEDULE = "* * * * *"


class InstanceTest(unittest.TestCase):
    def test_six_argument_constructor_uses_template_defaults(self):
        keyword = Instance("alpha", "recent-keyword", True, SCHEDULE, KEYWORD, "digest")
        authors = Instance("beta", "recent-uploader", True, SCHEDULE, {"mids": [1]}, "digest")
        self.assertEqual(keyword.timeout_seconds, 240)
        self.assertEqual(authors.timeout_seconds, 540)


@unittest.skipUnless(find_spec("yaml") and find_spec("croniter"), "requires the fetcher extra")
class ConfigTest(unittest.TestCase):
    def test_bundled_example_is_disabled_by_default(self):
        with tempfile.TemporaryDirectory() as directory:
            registered = instances(Path(directory))
        name = "recent-keyword_example-song"
        example = registered[name]
        self.assertFalse(example.enabled)
        self.assertEqual(example.schedule, "*/10 * * * *")
        self.assertEqual(example.params, dict(keyword="Example song", lookback_hours=[24, 12, 1]))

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
