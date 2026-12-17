"""Compare the planned starts of individual instances offline for pull requests."""

import csv
import heapq
import math
import sys
import time
from collections import Counter, defaultdict
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

from ..config import BUNDLED, load_registry
from .schedule import DEFAULT_ZONE, interval_seconds, ticks


def _load(queue, side, folder, start, end):
    """Hold one next slot per interval instance or distinct cron expression."""
    def add(expression, ids, period=None):
        stream = ticks(expression, DEFAULT_ZONE, start - 1, ids[0])
        first = next(stream)
        if first < end:
            # Avoid retaining an iterator for every monthly instance.
            if period is not None and first + period >= end:
                stream = None
            queue.append((first, side, ids, stream))

    crons = defaultdict(list)
    enabled = 0
    registry = load_registry(folder, allow_empty=True)
    for instance in registry.values():
        if not instance.enabled:
            continue
        enabled += 1
        period = interval_seconds(instance.schedule)
        if period is None:
            crons[instance.schedule].append(instance.instance_id)
        else:
            add(instance.schedule, [instance.instance_id], period)
    for expression, ids in crons.items():
        add(expression, ids)
    return Counter(registered=len(registry), enabled=enabled)


def _slots(queue, end):
    heapq.heapify(queue)
    while queue:
        due = queue[0][0]
        starts = ([], [])
        while queue and queue[0][0] == due:
            _, side, ids, stream = heapq.heappop(queue)
            starts[side].extend(ids)
            if stream is None:
                continue
            following = next(stream)
            if following < end:
                heapq.heappush(queue, (following, side, ids, stream))
        yield due, sorted(starts[0]), sorted(starts[1])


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


def _hourly_chart(base, proposed):
    """Use a shared scale for both rows and reserve dots for empty hours."""
    peak = max(max(base), max(proposed))

    def bars(counts):
        levels = "·▁▂▃▄▅▆▇█"
        row = "".join(levels[math.ceil(8 * count / peak)] if count else "·" for count in counts)
        return " ".join(row[i:i + 6] for i in range(0, 24, 6))

    scale = (f"Both rows share a scale from zero (`·`) to {peak:,} starts."
             if peak else "No starts planned in either revision.")
    return ["", f"**Planned starts by hour** (30-day totals in {DEFAULT_ZONE})", "",
            "```text", "Hour  00-05  06-11  12-17  18-23",
            f"Base  {bars(base)}", f"PR    {bars(proposed)}", "```", scale]


def preview(base, proposed, output, start):
    end = start + 30 * 86400
    zone = ZoneInfo(DEFAULT_ZONE)

    def stamp(second):
        return datetime.fromtimestamp(second, zone).isoformat()

    queue = []
    stats = [_load(queue, side, folder, start, end) for side, folder in enumerate((base, proposed))]
    output.mkdir(parents=True, exist_ok=True)
    hourly = ([0] * 24, [0] * 24)
    changes = Counter()
    examples = {}

    def example_order(key):
        return key[0] not in ("new", "increased"), -key[2], examples[key]

    with (output / "schedule.csv").open("w", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(["scheduled_at", "base_starts", "pr_starts", "overlap",
                         "base_instance_ids", "pr_instance_ids"])
        for due, before, after in _slots(queue, end):
            local = datetime.fromtimestamp(due, zone)
            for counts, hours, ids in zip(stats, hourly, (before, after)):
                hours[local.hour] += len(ids)
                counts["total"] += len(ids)
                counts["peak"] = max(counts["peak"], len(ids))
                counts["overlaps"] += len(ids) >= 2
            flag = overlap(before, after)
            changes[flag] += 1
            if len(after) >= 2:
                # Retain a bounded sample even with many distinct collisions.
                key = (flag, len(before), len(after), tuple(after[:5]))
                examples.setdefault(key, due)
                if len(examples) > 5:
                    del examples[max(examples, key=example_order)]
            writer.writerow([local.isoformat(), len(before), len(after), flag, " ".join(before), " ".join(after)])

    lines = ["## Fetcher schedule preview", "",
             f"30 days in {DEFAULT_ZONE} from {stamp(start)} up to {stamp(end)} (exclusive).", "",
             "| Metric | Base | PR |", "| --- | ---: | ---: |"]
    metrics = {"registered": "Registered instances", "enabled": "Enabled instances",
               "total": "Planned starts",
               "peak": "Peak starts in one second", "overlaps": "Slots with overlaps"}
    for field, metric in metrics.items():
        lines.append(f"| {metric} | {stats[0][field]} | {stats[1][field]} |")
    warnings = changes["new"] + changes["increased"]
    lines += ["", f"**{changes['new']} new, {changes['increased']} increased, "
              f"{changes['resolved']} resolved overlap slots.**", "",
              "Each enabled instance has its own schedule. Actual starts depend on available capacity "
              "and the duration of earlier runs."]
    lines.extend(_hourly_chart(*hourly))
    if examples:
        lines += ["", "### Overlap examples", "",
                  "| First occurrence | Base → PR | Overlap | PR instances |", "| --- | ---: | --- | --- |"]
        for key in sorted(examples, key=example_order):
            flag, a, b, names = key
            due = examples[key]
            ids = ", ".join(f"`{name}`" for name in names)
            if b > len(names):
                ids += f" and {b - len(names)} more"
            lines.append(f"| {stamp(due)} | {a} → {b} | {flag} | {ids} |")
    lines += ["", "See `schedule.csv` for all planned slots and instance IDs.", ""]
    (output / "summary.md").write_text("\n".join(lines), encoding="utf-8")
    return warnings


if __name__ == "__main__":
    start = (int(time.time()) // 60 + 1) * 60
    count = preview(Path(sys.argv[1]), BUNDLED, Path(sys.argv[2]), start)
    if count:
        print(f"::warning::{count} new or increased schedule overlaps. See the schedule preview.")
