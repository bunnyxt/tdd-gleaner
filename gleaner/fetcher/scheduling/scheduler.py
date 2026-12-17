"""Run one foreground cron scheduler per runtime, with independent child budgets."""

import heapq
import os
import signal
import sys
import time
import uuid
from dataclasses import dataclass
from subprocess import Popen
from typing import Optional

from ..config import instances
from ..execution.runner import preserve_interrupted, recover_interrupted
from .history import History
from .schedule import DEFAULT_ZONE, missed_slots, scheduler_lock, ticks


MAX_CONCURRENCY = 10
DRAIN_SECONDS = 30
KILL_GRACE = 5


@dataclass
class Child:
    process: Popen
    run_id: str
    due: int
    started_at: int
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
    def __init__(self, root, now, hours=None, zone=DEFAULT_ZONE):
        if hours is not None and hours <= 0:
            raise ValueError("expected a positive duration in hours")
        self.root = root
        self.zone = zone
        self.end = None if hours is None else now + hours * 3600
        self.children = {}
        self.stopping = False
        # Only runners own cron slots. Their fetchers execute in the same child.
        self.runners = {name: runner for name, runner in instances(root).items() if runner.enabled}
        self.ticks = {name: ticks(runner.schedule, zone, now - 1) for name, runner in self.runners.items()}
        self.upcoming = []
        self.waiting_through = None
        for name in self.ticks:
            self.advance(name)

        self.history = History(root)
        self.interrupted = self.history.unfinished()
        self.reconcile()
        slots = list(missed_slots(self.history, now)) + [(name, due) for due, name in self.upcoming]
        schedules = [(name, self.runners[name].schedule, zone, self.end) for _, name in self.upcoming]
        self.history.replace_upcoming(now - 1, slots, schedules)
        if not self.runners:
            raise ValueError("no enabled runners")

    def reconcile(self):
        # An orphan may still be holding its instance lock after a parent crash.
        self.interrupted = [row for row in self.interrupted
                            if not recover_interrupted(self.history, row)]

    def advance(self, name, *, started=None, through=None):
        """Keep one heap entry per idle runner. Crossed slots never start a child."""
        skipped = []
        for due in self.ticks[name]:
            if self.end is not None and due >= self.end:
                break
            if through is None or due > through:
                heapq.heappush(self.upcoming, (due, name))
                return [(name, due)], skipped
            reason = "previous_pending" if due < started else "previous_running"
            skipped.append((name, due, reason))
        return [], skipped

    def reschedule(self, name, started, now):
        slots, skipped = self.advance(name, started=started, through=now)
        self.history.plan(slots, skipped=skipped)

    def dispatch(self, name, due):
        if self.history.decided(name, due):
            # Same-second restart. A skip is final even though it has no run ID.
            slots, _ = self.advance(name)
            self.history.plan(slots)
            return
        now = int(time.time())
        if self.stopping or (self.end is not None and now >= self.end):
            self.history.plan([], missed=[(name, due)])
            return
        runner = self.runners[name]
        budget = runner.timeout_seconds
        if self.end is not None:
            budget = min(budget, self.end - now)
        # Let the worker publish partial results before the hard process limit.
        deadline = now + budget - min(5, budget // 10)
        # Reserve the slot under the scheduler lock, before a child can outlive us.
        run_id = uuid.uuid4().hex
        self.history.start(name, run_id, now, due)
        command = [sys.executable, "-I", "-m", "gleaner", "fetcher", "--root", str(self.root),
                   "run", name, "--timezone", self.zone, "--scheduled-at", str(due), "--deadline", str(deadline),
                   "--run-id", run_id, "--schedule-sha256", runner.schedule_digest]
        try:
            process = Popen(command, cwd=self.root, start_new_session=True)
        except OSError as exc:
            self.history.record_outcome(name, due, now, "failed", f"unable to start child: {exc}")
            self.reschedule(name, now, int(time.time()))
            return
        self.children[name] = Child(process, run_id, due, now, time.monotonic() + budget)

    def reap(self, stop_by=float("inf")):
        for name, child in list(self.children.items()):
            code = child.check(time.monotonic(), stop_by)
            if code is None:
                continue
            del self.children[name]
            if child.reason or code:
                error = {"timed_out": "runner timeout", "failed": "scheduler shutdown"}.get(
                    child.reason, f"child exited with status {code}")
                self.history.record_outcome(name, child.due, int(time.time()), child.reason or "failed", error)
                if child.reason or code < 0:
                    preserve_interrupted(self.root, self.history.show(child.run_id))
            self.reschedule(name, child.started_at, int(time.time()))

    def tick(self):
        self.reap()
        if self.interrupted:
            self.reconcile()
        waiting = self.waiting_through
        self.waiting_through = None
        active = {row["fetcher_id"] for row in self.interrupted}
        while self.upcoming and not self.stopping:
            now = int(time.time())
            due, name = self.upcoming[0]
            if due > now:
                break
            ended = self.end is not None and now >= self.end
            # Unobserved cron minutes after sleep are gaps. A slot already
            # waiting for a process remains eligible regardless of its age.
            missed = ended or (due + 60 <= now and (waiting is None or due > waiting))
            if not missed and name not in active and len(self.children) + len(active) >= MAX_CONCURRENCY:
                self.waiting_through = now
                break
            heapq.heappop(self.upcoming)
            if missed:
                slots, _ = self.advance(name)
                self.history.plan(slots, missed=[(name, due)])
            elif name in active:
                slots, _ = self.advance(name)
                self.history.plan(slots, skipped=[(name, due, "previous_running")])
            else:
                self.dispatch(name, due)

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


def start(root, hours=None, zone=DEFAULT_ZONE):
    with scheduler_lock(root):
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
                scheduler.history.end_session()
            finally:
                for sig, handler in handlers.items():
                    signal.signal(sig, handler)
        return dict(instances=len(scheduler.runners), stopped_at=int(time.time()))
