import csv
import json
import tempfile
import unittest
from dataclasses import asdict
from importlib.util import find_spec
from pathlib import Path
from unittest.mock import patch

from gleaner.fetcher.cli import main
from gleaner.fetcher.config import instances, load_registry, scheduled_instance
from gleaner.fetcher.uploader_registry import excluded_mids, generate


class UploaderRegistryTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.folder = Path(directory.name)
        self.exclusions = self.folder / "excluded_mids.txt"
        self.exclusions.write_text("12\n34\n")
        self.source = self.folder / "input.csv"
        self.output = self.folder / "output"

    def test_exclusions_require_unique_canonical_mids(self):
        self.assertEqual(excluded_mids(self.folder), {"12", "34"})
        for text in ("12\n12", "012", "0", "-1", "１２", "12 ", "12,reason", "\n", str(2**63)):
            self.exclusions.write_text(text)
            with self.subTest(text=text), self.assertRaisesRegex(ValueError, "excluded_mids.txt"):
                excluded_mids(self.folder)
        self.exclusions.unlink()
        with self.assertRaisesRegex(ValueError, "excluded_mids.txt"):
            excluded_mids(self.folder)

    def test_filter_preserves_repeated_windows_and_all_columns(self):
        self.source.write_text("instance_id,start,end\nrecent-uploader_12,1,2\n"
                               "recent-uploader_56,1,2\nrecent-uploader_56,2,3\n")
        counts = generate(self.source, self.output, self.folder, build=False)
        self.assertEqual(counts, {"kept": 2, "excluded": 1})
        self.assertEqual((self.output / "effective.csv").read_text(),
                         "instance_id,start,end\nrecent-uploader_56,1,2\nrecent-uploader_56,2,3\n")
        self.assertEqual((self.output / "excluded.csv").read_text(), "instance_id,start,end\nrecent-uploader_12,1,2\n")
        self.assertFalse((self.output / "instances").exists())

    def test_invalid_inputs_leave_no_output(self):
        for build, text in [(True, "mid,interval\n12,30d\n"), (True, "mid,interval\n56,1h\n056,7d\n"),
                            (True, "mid,interval\n56,1m\n"), (False, "mid,mid\n12,56\n"),
                            (False, "mid,instance_id\n56,recent-uploader_12\n"),
                            (False, "instance_id\nrecent-keyword_56\n"),
                            (False, "mid,template\n56,recent-keyword\n")]:
            self.source.write_text(text)
            with self.subTest(text=text), self.assertRaises(ValueError):
                generate(self.source, self.output, self.folder, build=build)
            self.assertFalse(self.output.exists())

    @unittest.skipUnless(find_spec("yaml") and find_spec("croniter"), "requires the fetcher extra")
    def test_build_filters_all_intervals_and_round_trips(self):
        for period in ("1h", "1d", "7d", "30d"):
            self.source.write_text(f"mid,interval\n0012,{period}\n56,{period}\n")
            output = self.folder / period
            with patch("gleaner.fetcher.cli.BUNDLED", self.folder), patch("builtins.print") as log:
                self.assertEqual(main(["build-uploaders", str(self.source), str(output)]), 0)
                self.assertEqual(json.loads(log.call_args.args[0]), {"kept": 1, "excluded": 1})
            registry = load_registry(output / "instances")
            self.assertEqual(list(registry), ["recent-uploader_56"])
            self.assertEqual(registry["recent-uploader_56"].schedule, period)
            with (output / "excluded.csv").open() as stream:
                self.assertEqual(list(csv.DictReader(stream)), [{"mid": "0012", "interval": period}])

    @unittest.skipUnless(find_spec("yaml") and find_spec("croniter"), "requires the fetcher extra")
    def test_validate_rejects_single_and_grouped_declarations(self):
        path = self.folder / "group.yaml"
        for params in ("mid: 12", 'mids: [56, "0012"]'):
            path.write_text(f"template: recent-uploader\nschedule: {{interval: 1d}}\nparams: {{{params}}}\n")
            with self.subTest(params=params), self.assertRaisesRegex(ValueError, "group.yaml.*recent-uploader_12"):
                load_registry(self.folder)

    @unittest.skipUnless(find_spec("yaml") and find_spec("croniter"), "requires the fetcher extra")
    def test_exclusion_change_blocks_cached_and_uncached_runs(self):
        path = self.folder / "author.yaml"
        path.write_text("template: recent-uploader\nschedule: {interval: 1d}\nparams: {mid: 56}\n")
        name = "recent-uploader_56"
        with patch("gleaner.fetcher.config.BUNDLED", self.folder):
            snapshot = json.dumps(asdict(instances()[name]))
            self.exclusions.write_text("56\n")
            for cached in (None, snapshot):
                with self.assertRaisesRegex(ValueError, "excluded_mids.txt"):
                    scheduled_instance(name, path.name, cached)
            with self.assertRaisesRegex(ValueError, "excluded_mids.txt"):
                instances(name)
