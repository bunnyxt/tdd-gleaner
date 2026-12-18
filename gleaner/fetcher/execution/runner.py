"""Run one instance, keeping network waits outside database transactions."""

import os
import time
import uuid
from contextlib import ExitStack
from datetime import datetime, timezone
from pathlib import Path

from ...service import BilibiliService, EvocalrankService
from .. import delivery
from ..database import bind_instance, bind_runtime, connect
from ..scheduling.history import History
from .pages import Pages
from .runtime import AlreadyRunning, instance_lock
from .state import publish


def outcome(records):
    statuses = {record["status"] for record in records}
    if not statuses or statuses == {"complete"}:
        return "complete"
    return "failed" if statuses == {"failed"} else "partial"


def counts(attempts):
    return dict(requests=sum(a["sent"] for a in attempts),
                failed_attempts=sum(a["sent"] and a["outcome"] != "ok" for a in attempts))


def collect(instance, template, run, log_dir, transport, config, sleep, deadline):
    if instance.template == "evocalrank":
        client_type = EvocalrankService
        if config is None:
            config = {}
    else:
        client_type = BilibiliService
    if config is None:
        config = os.environ.get("GLEANER_BILIBILI_CONFIG")
        if not config:
            raise ValueError("set GLEANER_BILIBILI_CONFIG to a private service configuration file")
    pages = Pages(log_dir, config, client_type=client_type, transport=transport, sleep=sleep, deadline=deadline)
    run["attempts"] = pages.attempts
    try:
        end = run["scheduled_at"] or run["started_at"]
        if "window" in run:
            bounds = run["window"]
            hits, windows = template.fetch(bounds["end"], pages, start=bounds["start"])
        elif instance.template == "evocalrank":
            hits, windows = template.fetch(end, pages)
        else:
            hits, windows = template.fetch(end, pages, interval_seconds=run["interval_seconds"])
    finally:
        for attempt in pages.attempts:
            attempt["instance_id"] = instance.instance_id
        run.update(counts(pages.attempts))
    for window in windows:
        window["instance_id"] = instance.instance_id
    run.update(windows=windows, status=outcome(windows))
    if run["status"] != "complete":
        errors = [error for attempt in pages.attempts for error in attempt["errors"]]
        errors.extend(w["error"] for w in windows if w.get("error"))
        run["error"] = errors[-1] if errors else None
    return hits


def _reserve(history, name, scheduled, run_id):
    if run_id is not None:
        row = history.show(run_id)
        if (scheduled is None or row["status"] != "running" or row["run_id"] != run_id
                or row["scheduled_at"] != scheduled or row["instance_id"] != name):
            raise ValueError("invalid scheduler reservation")
        return run_id, row["started_at"]
    run_id = uuid.uuid4().hex
    started = int(time.time())
    if scheduled is not None:
        history.plan([(name, scheduled)])
    if not history.start(name, run_id, started, scheduled):
        raise ValueError("scheduled slot already decided")
    return run_id, started


def run_instance(root: Path, instance, scheduled=None, *, transport=None, config=None,
                 sleep=time.sleep, deadline=None, run_id=None, window=None, interval_seconds=None, zone=None):
    if not instance.enabled:
        raise ValueError("instance is disabled")
    if window is not None and (scheduled is not None or instance.template == "evocalrank"
                               or not 0 < window[0] < window[1]):
        raise ValueError("expected a manual video listing window with positive ordered bounds")
    history = History(root)
    url = delivery.checker_url()
    name = instance.instance_id
    template = instance.build()
    with ExitStack() as locks:
        try:
            locks.enter_context(instance_lock(root / "locks" / name))
            busy = False
        except AlreadyRunning:
            busy = True
        with connect() as db:
            bind_runtime(db, root, url)
            bind_instance(db, instance)
            if not busy:
                template.initialize(db, name)
        run_id, started = _reserve(history, name, scheduled, run_id)
        run = dict(instance_id=name, template=instance.template, run_id=run_id, scheduled_at=scheduled,
                   started_at=started, delivery_enabled=bool(url), config_sha256=instance.digest,
                   params=instance.params, timezone=zone, requests=0, failed_attempts=0,
                   windows=[], attempts=[], error=None)
        if window is not None:
            run["window"] = dict(start=window[0], end=window[1])
        elif instance.template in ("recent-keyword", "recent-uploader"):
            run["interval_seconds"] = interval_seconds
        date = datetime.fromtimestamp(started, timezone.utc).date().isoformat()
        log_dir = root / "logs" / "fetcher" / date / name / run_id
        try:
            candidates = {}
            if busy:
                run.update(status="skipped", skip_reason="instance_busy", error="instance already running")
            else:
                try:
                    candidates = collect(instance, template, run, log_dir, transport, config, sleep, deadline)
                except (OSError, ValueError) as exc:
                    run.update(status="failed", error=str(exc))
            publish(run, template, candidates)
        except KeyboardInterrupt:
            history.interrupted(run_id, int(time.time()), run["requests"], run["failed_attempts"])
            raise
        except Exception as exc:
            # A commit may have succeeded even if its acknowledgement was lost.
            history.record_outcome(run_id, int(time.time()), "failed", type(exc).__name__)
            raise
        return run
