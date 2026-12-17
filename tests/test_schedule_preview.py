import csv
import json
import tempfile
import unittest
from datetime import datetime
from importlib.util import find_spec
from pathlib import Path
from zoneinfo import ZoneInfo

from gleaner.fetcher.scheduling.preview import overlap, preview


@unittest.skipUnless(find_spec("yaml") and find_spec("croniter"), "requires the fetcher extra")
class SchedulePreviewTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        root = Path(directory.name)
        self.base, self.pr, self.out = root / "base", root / "pr", root / "report"
        self.base.mkdir()
        self.pr.mkdir()
        self.start = int(datetime(2030, 1, 1, 8, tzinfo=ZoneInfo("Asia/Shanghai")).timestamp())

    def add(self, folder, name, cron, mids, enabled=True):
        config = dict(template="recent-uploader", schedule=cron, enabled=enabled, params={"mids": mids})
        (folder / name).write_text(json.dumps(config))

    def report(self):
        warnings = preview(self.base, self.pr, self.out, self.start)
        summary = (self.out / "summary.md").read_text()
        with (self.out / "schedule.csv").open(newline="") as stream:
            return warnings, summary, list(csv.DictReader(stream))

    def test_compares_the_same_window_and_counts_one_launch_per_group(self):
        for folder in (self.base, self.pr):
            self.add(folder, "group-a.yaml", "0 8 * * *", [1, 2])
        self.add(self.pr, "group-b.yml", "0 8 * * 1", [3])
        self.add(self.pr, "inactive.yaml", "0 8 * * *", [4], enabled=False)
        warnings, summary, rows = self.report()
        self.assertEqual(len(rows), 30)
        self.assertEqual(rows[0]["scheduled_at"], "2030-01-01T08:00:00+08:00")
        self.assertEqual(rows[-1]["scheduled_at"], "2030-01-30T08:00:00+08:00")
        self.assertEqual(warnings, 4)
        self.assertIn("| Planned starts | 30 | 34 |", summary)
        self.assertIn("| Peak starts in one second | 1 | 2 |", summary)
        collisions = [r for r in rows if r["overlap"] == "new"]
        self.assertEqual(len(collisions), 4)
        self.assertEqual(collisions[0]["pr_runner_ids"], "group-a group-b")
        self.assertEqual(collisions[0]["pr_fetchers"], "3")

    def test_resolved_and_unchanged_collisions_do_not_warn(self):
        for folder in (self.base, self.pr):
            for i in (1, 2):
                self.add(folder, f"group-{i}.yaml", "0 8 * * *", [i])
        self.assertEqual(self.report()[0], 0)
        self.add(self.pr, "group-2.yaml", "5 8 * * *", [2])
        warnings, summary, rows = self.report()
        self.assertEqual(warnings, 0)
        self.assertIn("30 resolved", summary)
        self.assertEqual([r["overlap"] for r in rows[:2]], ["resolved", ""])

    def test_disabling_all_schedules_retains_the_old_slots(self):
        self.add(self.base, "active.yaml", "0 8 * * *", [1])
        self.add(self.pr, "active.yaml", "0 8 * * *", [1], enabled=False)
        warnings, summary, rows = self.report()
        self.assertEqual(warnings, 0)
        self.assertEqual(len(rows), 30)
        self.assertIn("| Planned starts | 30 | 0 |", summary)
        self.assertEqual(self.report()[1:], (summary, rows))

    def test_changes_to_existing_collisions(self):
        self.assertEqual(overlap(["a", "b"], ["b", "c"]), "changed")
        self.assertEqual(overlap(["a", "b"], ["a", "b", "c"]), "increased")
        self.assertEqual(overlap(["a", "b", "c"], ["a", "b"]), "reduced")
