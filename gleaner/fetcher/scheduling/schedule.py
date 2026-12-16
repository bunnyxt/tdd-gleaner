"""Exclusive scheduler ownership and cron iteration."""

import fcntl
from contextlib import contextmanager
from datetime import datetime
from zoneinfo import ZoneInfo

DEFAULT_ZONE = "Asia/Shanghai"


@contextmanager
def scheduler_lock(root):
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    with (root / "scheduler.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise ValueError("a scheduler is already active in this runtime") from None
        yield


def ticks(expression, zone, after):
    from croniter import croniter

    iterator = croniter(expression, datetime.fromtimestamp(after, ZoneInfo(zone)))
    while True:
        yield int(iterator.get_next(float))


def planned_interval(expression, zone, at):
    """Seconds between the last two configured slots at or before the cutoff."""
    from croniter import croniter

    # get_prev is exclusive. Include this slot even at an exact minute boundary.
    iterator = croniter(expression, datetime.fromtimestamp(at + 1, ZoneInfo(zone)))
    latest = int(iterator.get_prev(float))
    previous = int(iterator.get_prev(float))
    return latest - previous


def missed_slots(history, now):
    """Account for downtime under the old settings without replaying requests."""
    for row in history.previous_schedules():
        last = row["last_slot"]
        end = min(now, row["ends_at"] or now)
        if last is not None and last < end:
            for due in ticks(row["expression"], row["timezone"], last):
                if due >= end:
                    break
                yield row["fetcher_id"], due
