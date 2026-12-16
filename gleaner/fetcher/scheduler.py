"""Run one foreground cron scheduler per runtime, with independent child budgets."""

import json
import os
import signal
import sys
import time
import uuid
from dataclasses import dataclass
from subprocess import Popen
from typing import Optional

from .config import instances
from .history import History
from .runner import preserve_interrupted, recover_interrupted
from .schedule import missed_slots, ticks, trial_lock


DRAIN_SECONDS = 30
KILL_GRACE = 5


@dataclass
class Child:
    process: Popen
    run_id: str
    due: int
    expires: float
    reason: Optional[str] = None
    kill_at: Optional[float] = None

    def signal_group(self, sig):
        try:
            os.killpg(self.process.pid, sig)
        except ProcessLookupError:
            pass

    def check(self, clock, stop_by):
        """Use a monotonic clock for process limits, independent of cron time."""
        code = self.process.poll()
        if code is not None:
            if self.kill_at is not None:
                # The group leader may have exited before one of its helpers.
                self.signal_group(signal.SIGKILL)
            return code
        if self.reason is None and clock >= min(self.expires, stop_by):
            self.reason = "timed_out" if self.expires <= stop_by else "failed"
            self.signal_group(signal.SIGTERM)
            self.kill_at = clock + KILL_GRACE
        elif self.kill_at is not None and clock >= self.kill_at:
            self.signal_group(signal.SIGKILL)
            self.kill_at = None
        return None


class Scheduler:
    def __init__(self, root, now, hours=None, zone="Asia/Shanghai"):
        if hours is not None and hours <= 0:
            raise ValueError("expected a positive duration in hours")
        plan = root / "plan.json"
        if plan.exists() and json.loads(plan.read_text(encoding="utf-8"))["end"] > now:
            raise ValueError("an unexpired trial plan already exists")
        self.root = root
        self.end = None if hours is None else now + hours * 3600
        self.children = {}
        self.stopping = False
        self.configs = {name: c for name, c in instances(root).items() if c.enabled}
        self.ticks = {name: ticks(c.schedule, zone, now - 1) for name, c in self.configs.items()}
        self.upcoming = {}
        for name in self.ticks:
            self.advance(name)

        self.history = History(root)
        self.interrupted = self.history.unfinished()
        self.reconcile()
        slots = list(missed_slots(self.history, now)) + list(self.upcoming.items())
        schedules = [(name, self.configs[name].schedule, zone, self.end) for name in self.upcoming]
        self.history.replace_upcoming(now - 1, slots, schedules)
        if not self.configs:
            raise ValueError("no enabled fetcher instances")

    def reconcile(self):
        # An orphan may still be holding its instance lock after a parent crash.
        self.interrupted = [row for row in self.interrupted
                            if not recover_interrupted(self.history, row)]

    def advance(self, name):
        due = next(self.ticks[name])
        if self.end is None or due < self.end:
            self.upcoming[name] = due
        else:
            self.upcoming.pop(name, None)

    def dispatch(self, name, due):
        if self.history.has_run(name, due):
            return
        now = int(time.time())
        if self.stopping or now >= due + 60 or (self.end is not None and now >= self.end):
            return
        if name in self.children:
            self.history.record_outcome(name, due, now, "skipped", "instance already running")
            return

        config = self.configs[name]
        budget = config.timeout_seconds
        if self.end is not None:
            budget = min(budget, self.end - now)
        # Let the worker publish partial results before the hard process limit.
        deadline = now + budget - min(5, budget // 10)
        # Reserve the slot under the scheduler lock, before a child can outlive us.
        run_id = uuid.uuid4().hex
        self.history.start(name, run_id, now, due)
        command = [sys.executable, "-I", "-m", "gleaner", "fetcher", "--root", str(self.root),
                   "run", name, "--scheduled-at", str(due), "--deadline", str(deadline),
                   "--run-id", run_id, "--schedule-sha256", config.schedule_digest]
        try:
            process = Popen(command, cwd=self.root, start_new_session=True)
        except OSError as exc:
            self.history.record_outcome(name, due, now, "failed", f"unable to start child: {exc}")
            return
        self.children[name] = Child(process, run_id, due, time.monotonic() + budget)

    def reap(self, stop_by=float("inf")):
        for name, child in list(self.children.items()):
            code = child.check(time.monotonic(), stop_by)
            if code is None:
                continue
            del self.children[name]
            if child.reason or code:
                error = {"timed_out": "instance timeout", "failed": "scheduler shutdown"}.get(
                    child.reason, f"child exited with status {code}")
                self.history.record_outcome(name, child.due, int(time.time()), child.reason or "failed", error)
                if child.reason or code < 0:
                    preserve_interrupted(self.root, self.history.show(child.run_id))

    def tick(self):
        self.reap()
        if self.interrupted:
            self.reconcile()
        now = int(time.time())
        new_slots = []
        for name, due in list(self.upcoming.items()):
            if self.stopping or due > now:
                continue
            # Record expired slots as missing, including after a machine sleep.
            while name in self.upcoming and self.upcoming[name] <= now:
                due = self.upcoming[name]
                self.advance(name)
                if name in self.upcoming:
                    new_slots.append((name, self.upcoming[name]))
                if now < due + 60:
                    self.dispatch(name, due)
        if new_slots:
            self.history.plan(new_slots)

    def stop(self, signum, frame):
        self.stopping = True

    def drain(self):
        stop_by = time.monotonic() + DRAIN_SECONDS
        while self.children:
            self.reap(stop_by)
            if time.monotonic() > stop_by + KILL_GRACE + 5 and self.children:
                raise RuntimeError("child process groups did not exit after SIGKILL")
            if self.children:
                time.sleep(0.2)


def start(root, hours=None, zone="Asia/Shanghai"):
    with trial_lock(root):
        scheduler = Scheduler(root, int(time.time()), hours, zone)
        handlers = {sig: signal.signal(sig, scheduler.stop) for sig in (signal.SIGINT, signal.SIGTERM)}
        try:
            while not scheduler.stopping:
                scheduler.tick()
                if scheduler.end is not None and time.time() >= scheduler.end:
                    break
                time.sleep(1)
        finally:
            try:
                scheduler.drain()
            finally:
                for sig, handler in handlers.items():
                    signal.signal(sig, handler)
        return dict(instances=len(scheduler.configs), stopped_at=int(time.time()))
