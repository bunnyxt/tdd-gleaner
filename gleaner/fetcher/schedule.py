"""Cron iteration and pinned, finite trial plans."""

import fcntl
import json
import subprocess
import sys
import time
from contextlib import contextmanager
from datetime import datetime
from zoneinfo import ZoneInfo

from ..util import canonical_json
from .config import instances
from .history import History


@contextmanager
def trial_lock(root):
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    with (root / "trial.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise ValueError("a scheduler or trial is already active in this runtime") from None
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


def make_plan(configs, start, hours, zone):
    if hours <= 0:
        raise ValueError("expected a positive duration in hours")
    end = start + hours * 3600
    slots = []
    settings = {}
    for name, config in configs.items():
        if not config.enabled:
            continue
        settings[name] = dict(schedule=config.schedule, config_sha256=config.digest)
        for due in ticks(config.schedule, zone, start - 1):
            if due >= end:
                break
            slots.append((name, due))
    if not slots:
        raise ValueError("no enabled instances are due in this interval")
    return dict(start=start, end=end, timezone=zone, instances=settings,
                slots=sorted(slots, key=lambda item: (item[1], item[0])))


def apply(root, hours, zone):
    with trial_lock(root):
        path = root / "plan.json"
        if path.exists() and json.loads(path.read_text())["end"] > time.time():
            raise ValueError("an unexpired plan already exists")
        start = (int(time.time()) // 60 + 1) * 60
        plan = make_plan(instances(root), start, hours, zone)
        temporary = root / "plan.tmp"
        temporary.write_text(canonical_json(plan) + "\n", encoding="utf-8")
        temporary.replace(path)
        history = History(root)
        history.replace_upcoming(start - 1, list(missed_slots(history, start)) + plan["slots"])
        return dict(start=plan["start"], end=plan["end"], timezone=zone,
                    instances=len(plan["instances"]), slots=len(plan["slots"]))


def wait_until(due, children, history):
    while time.time() < due:
        for child, (name, slot) in list(children.items()):
            if child.poll() is not None:
                if child.returncode:
                    history.child_exited(name, slot, int(time.time()), child.returncode)
                del children[child]
        time.sleep(max(0, min(10, due - time.time())))


def trial(root):
    with trial_lock(root):
        plan = json.loads((root / "plan.json").read_text(encoding="utf-8"))
        history = History(root)
        history.plan(plan["slots"])
        previous = history.history(None, plan["start"], plan["end"])
        started = {(r["fetcher_id"], r["scheduled_at"]) for r in previous if r["run_id"]}
        children = {}
        deadlines = {}
        upcoming = {}
        for name, due in reversed(plan["slots"]):
            deadlines[name, due] = upcoming.get(name, plan["end"])
            upcoming[name] = due
        for name, due in plan["slots"]:
            if (name, due) in started:
                continue
            wait_until(due, children, history)
            if time.time() >= min(due + 60, plan["end"]):
                continue  # Keep a missing slot visible instead of backdating a new search.
            command = [sys.executable, "-I", "-m", "gleaner", "fetcher", "--root", str(root),
                       "run", name, "--scheduled-at", str(due),
                       "--deadline", str(deadlines[name, due]),
                       "--config-sha256", plan["instances"][name]["config_sha256"]]
            try:
                child = subprocess.Popen(command, cwd=root)
            except OSError as exc:
                history.record_outcome(name, due, int(time.time()), "failed", f"unable to start child: {exc}")
                continue
            children[child] = (name, due)
        wait_until(plan["end"], children, history)
        for child, (name, slot) in children.items():
            if child.wait():
                history.child_exited(name, slot, int(time.time()), child.returncode)
        return history.status(None, plan["start"], plan["end"])
