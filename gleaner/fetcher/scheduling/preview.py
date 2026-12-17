"""Compare bundled cron schedules offline for pull request review."""

import csv
import sys
import time
from collections import Counter, defaultdict
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

from ..config import BUNDLED, SUFFIXES, read_instance
from .schedule import DEFAULT_ZONE, ticks


def plan(folder, start, end):
    groups = defaultdict(list)
    sizes = {}
    for path in sorted(folder.iterdir()):
        if path.suffix in SUFFIXES:
            runner = read_instance(path)
            if runner.enabled:
                groups[runner.schedule].append(runner.runner_id)
                sizes[runner.runner_id] = len(runner.fetchers)

    # Compute each distinct schedule once, even for large batches.
    slots = defaultdict(list)
    for expression, names in groups.items():
        for due in ticks(expression, DEFAULT_ZONE, start - 1):
            if due >= end:
                break
            slots[due].append(names)
    return slots, sizes


def overlap(before, after):
    if len(after) < 2:
        return "resolved" if len(before) >= 2 else ""
    if len(before) < 2:
        return "new"
    if len(after) > len(before):
        return "increased"
    if len(after) < len(before):
        return "reduced"
    return "unchanged" if before == after else "changed"


def preview(base, proposed, output, start):
    end = start + 30 * 86400
    zone = ZoneInfo(DEFAULT_ZONE)

    def stamp(second):
        return datetime.fromtimestamp(second, zone).isoformat()

    old, old_sizes = plan(base, start, end)
    new, new_sizes = plan(proposed, start, end)
    output.mkdir(parents=True, exist_ok=True)
    changes = Counter()
    examples = {}
    with (output / "schedule.csv").open("w", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(["scheduled_at", "base_starts", "pr_starts", "pr_fetchers",
                         "overlap", "base_runner_ids", "pr_runner_ids"])
        for due in sorted(old.keys() | new.keys()):
            before, after = (sorted(name for group in slots.get(due, ()) for name in group)
                             for slots in (old, new))
            flag = overlap(before, after)
            changes[flag] += 1
            if len(after) >= 2:
                # Keep one example per repeated collision, with a short list for review.
                key = (flag, len(before), len(after), tuple(after[:5]))
                examples.setdefault(key, due)
            writer.writerow([stamp(due), len(before), len(after), sum(new_sizes[n] for n in after),
                             flag, " ".join(before), " ".join(after)])

    def stats(slots, sizes):
        counts = [sum(map(len, groups)) for groups in slots.values()]
        return len(sizes), sum(counts), max(counts, default=0), sum(n >= 2 for n in counts)

    lines = ["## Fetcher schedule preview", "",
             f"30 days in {DEFAULT_ZONE} from {stamp(start)} up to {stamp(end)} (exclusive).", "",
             "| Metric | Base | PR |", "| --- | ---: | ---: |"]
    metrics = ("Enabled schedules", "Planned starts", "Peak starts in one second", "Slots with overlaps")
    for metric, a, b in zip(metrics, stats(old, old_sizes), stats(new, new_sizes)):
        lines.append(f"| {metric} | {a} | {b} |")
    warnings = changes["new"] + changes["increased"]
    lines += ["", f"**{changes['new']} new, {changes['increased']} increased, "
              f"{changes['resolved']} resolved overlap slots.**", "",
              "Each enabled group starts one process. Counts describe planned starts only. "
              "Request timing and execution duration can vary."]
    if examples:
        lines += ["", "### Overlap examples", "",
                  "| First occurrence | Base → PR | Overlap | PR runners |", "| --- | ---: | --- | --- |"]
        for (flag, a, b, names), due in sorted(
                examples.items(), key=lambda item: (item[0][0] not in ("new", "increased"),
                                                    -item[0][2], item[1]))[:5]:
            ids = ", ".join(f"`{name}`" for name in names)
            if b > len(names):
                ids += f" and {b - len(names)} more"
            lines.append(f"| {stamp(due)} | {a} → {b} | {flag} | {ids} |")
    lines += ["", "See `schedule.csv` for all planned slots and group IDs.", ""]
    (output / "summary.md").write_text("\n".join(lines), encoding="utf-8")
    return warnings


if __name__ == "__main__":
    start = (int(time.time()) // 60 + 1) * 60
    count = preview(Path(sys.argv[1]), BUNDLED, Path(sys.argv[2]), start)
    if count:
        print(f"::warning::{count} new or increased schedule overlaps. See the schedule preview.")
