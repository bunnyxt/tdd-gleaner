import csv
import hashlib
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

    def add(self, folder, name, schedule, mids, enabled=True):
        config = dict(template="recent-uploader", schedule=schedule, enabled=enabled, params={"mids": mids})
        (folder / name).write_text(json.dumps(config))

    def report(self):
        warnings = preview(self.base, self.pr, self.out, self.start)
        summary = (self.out / "summary.md").read_text()
        with (self.out / "schedule.csv").open(newline="") as stream:
            return warnings, summary, list(csv.DictReader(stream))

    def test_compares_the_same_window_and_counts_one_start_per_mid(self):
        for folder in (self.base, self.pr):
            self.add(folder, "group-a.yaml", "0 8 * * *", [1, 2])
        self.add(self.pr, "group-b.yml", "0 8 * * 1", [3])
        self.add(self.pr, "inactive.yaml", "0 8 * * *", [4], enabled=False)
        warnings, summary, rows = self.report()
        self.assertEqual(len(rows), 30)
        self.assertEqual(rows[0]["scheduled_at"], "2030-01-01T08:00:00+08:00")
        self.assertEqual(rows[-1]["scheduled_at"], "2030-01-30T08:00:00+08:00")
        self.assertEqual(warnings, 4)
        self.assertIn("| Registered instances | 2 | 4 |", summary)
        self.assertIn("| Enabled instances | 2 | 3 |", summary)
        self.assertIn("| Planned starts | 60 | 64 |", summary)
        self.assertIn("| Peak starts in one second | 2 | 3 |", summary)
        collisions = [r for r in rows if r["overlap"] == "increased"]
        self.assertEqual(len(collisions), 4)
        self.assertEqual(collisions[0]["pr_instance_ids"], "recent-uploader_1 recent-uploader_2 recent-uploader_3")
        self.assertEqual(collisions[0]["pr_starts"], "3")

    def test_hourly_chart_groups_local_hours_and_shares_one_scale(self):
        self.add(self.base, "early.yaml", "0 0 * * *", [1])
        self.add(self.pr, "late.yaml", "59 23 * * *", [2, 3])
        self.add(self.pr, "rare.yaml", "0 6 2 * *", [4])
        self.add(self.pr, "off.yaml", "0 12 * * *", [5], enabled=False)
        _, summary, _ = self.report()
        self.assertIn("30-day totals in Asia/Shanghai", summary)
        self.assertIn("Base  ▄····· ······ ······ ······", summary)
        self.assertIn("PR    ······ ▁····· ······ ·····█", summary)
        self.assertIn("to 60 starts", summary)
        self.assertIn("| Planned starts | 30 | 61 |", summary)

    def test_empty_chart_has_no_artificial_bars(self):
        self.add(self.pr, "off.yaml", "0 8 * * *", [1], enabled=False)
        _, summary, rows = self.report()
        self.assertEqual(rows, [])
        self.assertEqual(summary.count("······ ······ ······ ······"), 2)
        self.assertIn("No starts planned in either revision.", summary)

    def test_interval_phases_survive_renaming_splitting_and_reordering(self):
        self.add(self.base, "original.yaml", {"interval": "30d"}, [101, 102, 103])
        self.add(self.pr, "small.yaml", {"interval": "30d"}, [103, 101])
        self.add(self.pr, "more.yaml", {"interval": "30d"}, [102])
        warnings, summary, rows = self.report()
        self.assertEqual(warnings, 0)
        self.assertIn("| Planned starts | 3 | 3 |", summary)
        self.assertEqual(len(rows), 3)
        self.assertEqual({r["pr_instance_ids"] for r in rows}, {f"recent-uploader_{n}" for n in (101, 102, 103)})
        period = 30 * 86400
        for row in rows:
            self.assertEqual(row["base_instance_ids"], row["pr_instance_ids"])
            digest = hashlib.sha256(row["pr_instance_ids"].encode()).digest()
            phase = int.from_bytes(digest[:8], "big") % period
            self.assertEqual(datetime.fromisoformat(row["scheduled_at"]).timestamp(),
                             self.start + (phase - self.start) % period)

    def test_cron_and_interval_collisions_use_instance_ids_only(self):
        # The synthetic uploader's stable hourly offset is 30 minutes.
        self.add(self.pr, "authors.yaml", {"interval": "1h"}, [5])
        data = dict(template="recent-keyword", schedule={"cron": "30 8 * * *"},
                    params=dict(keywords={"example": "Example song", "more": "Another song"},
                                lookback_hours=[24, 1]))
        (self.pr / "songs.yaml").write_text(json.dumps(data))
        warnings, summary, rows = self.report()
        self.assertEqual(warnings, 30)
        self.assertEqual(len(rows), 720)
        self.assertIn("| Planned starts | 0 | 780 |", summary)
        self.assertIn("Base  ······ ······ ······ ······", summary)
        self.assertIn("PR    ▃▃▃▃▃▃ ▃▃█▃▃▃ ▃▃▃▃▃▃ ▃▃▃▃▃▃", summary)
        self.assertEqual(rows[0]["scheduled_at"], "2030-01-01T08:30:00+08:00")
        self.assertEqual(rows[0]["overlap"], "new")
        self.assertEqual(rows[0]["pr_instance_ids"], "recent-keyword_example recent-keyword_more recent-uploader_5")
        self.assertNotIn("Example song", summary + (self.out / "schedule.csv").read_text())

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
