"""Exclusive scheduler ownership and cron iteration."""

import fcntl
from contextlib import contextmanager
from datetime import datetime
from zoneinfo import ZoneInfo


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
