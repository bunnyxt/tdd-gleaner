"""Shared calendar and fixed-interval schedules, with one owner per runtime."""

import fcntl
import hashlib
import re
from contextlib import contextmanager
from datetime import datetime
from typing import Optional
from zoneinfo import ZoneInfo

DEFAULT_ZONE = "Asia/Shanghai"
_DURATION = re.compile(r"([1-9][0-9]*)([smhd])")


@contextmanager
def scheduler_lock(root):
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    with (root / "scheduler.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise ValueError("a scheduler is already active in this runtime") from None
        yield


def interval_seconds(expression: str) -> Optional[int]:
    match = _DURATION.fullmatch(expression)
    if not match:
        return None
    seconds = int(match[1]) * {"s": 1, "m": 60, "h": 3600, "d": 86400}[match[2]]
    if seconds > 2**63 - 1:
        raise ValueError("interval exceeds the supported timestamp range")
    return seconds


def parse_schedule(value) -> str:
    """Normalize YAML schedules to the expression also kept for restart recovery."""
    if isinstance(value, dict) and value.keys() == {"interval"}:
        expr = value["interval"]
        if not isinstance(expr, str) or interval_seconds(expr) is None:
            raise ValueError("expected a positive interval such as 10m, 1h or 30d")
        return expr
    if isinstance(value, dict) and value.keys() == {"cron"}:
        value = value["cron"]
    from croniter import croniter

    if not isinstance(value, str) or len(value.split()) != 5:
        raise ValueError("expected a five-field cron schedule or an interval")
    if re.search(r"\br\b", value, re.IGNORECASE):
        raise ValueError("random cron fields are unsupported, use an interval for stable offsets")
    # Parsing alone accepts impossible dates such as February 31.
    croniter(value, 0).get_next(float)
    return value


def ticks(expression, zone, after, instance_id=None):
    """Yield scheduled Unix seconds strictly after the given time."""
    period = interval_seconds(expression)
    if period is not None:
        if not instance_id:
            raise ValueError("interval schedules require an instance ID")
        digest = hashlib.sha256(instance_id.encode("utf-8")).digest()
        offset = int.from_bytes(digest[:8], "big") % period
        due = after + period - (after - offset) % period
        while True:
            yield due
            due += period

    from croniter import croniter

    iterator = croniter(expression, datetime.fromtimestamp(after, ZoneInfo(zone)))
    while True:
        yield int(iterator.get_next(float))


def planned_interval(expression, zone, at):
    """Seconds between the last two configured slots at or before the cutoff."""
    period = interval_seconds(expression)
    if period is not None:
        return period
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
            for due in ticks(row["expression"], row["timezone"], last, row["instance_id"]):
                if due >= end:
                    break
                yield row["instance_id"], due
