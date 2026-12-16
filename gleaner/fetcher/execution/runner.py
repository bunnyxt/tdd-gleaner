"""Run a single instance and publish an immutable, file-only candidate batch."""

import json
import os
import sqlite3
import time
import uuid
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path

from ...service import BilibiliService, EvocalrankService
from ...util import canonical_json, sha256_file
from ..scheduling.history import History
from .pages import Pages
from .runtime import AlreadyRunning, instance_lock, runtime


def write_rows(path, manifest, rows):
    with path.open("w", encoding="utf-8") as stream:
        for aid, origins in rows.items():
            metadata = dict(fetcher_id=manifest["fetcher_id"], run_id=manifest["run_id"],
                            origins=origins)
            item = dict(aid=int(aid), metadata=metadata)
            if manifest["template"] == "evocalrank":
                item["force_include"] = True
            print(canonical_json(item), file=stream)


def seal(directory, manifest, candidates, new):
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    write_rows(directory / "candidates.jsonl", manifest, candidates)
    write_rows(directory / "outbox.jsonl", manifest, new)
    observed = manifest["status"] in ("complete", "partial")
    manifest.update(finished_at=int(time.time()), candidates=len(candidates) if observed else None,
                    locally_queued=len(new), submitted=0)
    (directory / "manifest.json").write_text(canonical_json(manifest) + "\n", encoding="utf-8")
    (directory / "README.md").write_text(
        "# Discovery sample\n\nThe manifest lists each query and raw response. "
        "Candidates retain all observations. The outbox contains only newly exported items "
        "for this instance. No items were submitted. Verify with "
        "`shasum -a 256 -c CHECKSUMS.sha256`.\n", encoding="utf-8")
    write_checksums(directory)


def write_checksums(directory):
    files = sorted(p for p in directory.rglob("*") if p.is_file() and p.name != "CHECKSUMS.sha256")
    with (directory / "CHECKSUMS.sha256").open("w", encoding="utf-8") as checks:
        for path in files:
            print(sha256_file(path), path.relative_to(directory), sep="  ", file=checks)


def preserve_interrupted(root, row):
    """Keep evidence private and unpublished. Never rewrite a sealed batch."""
    date = datetime.fromtimestamp(row["started_at"], timezone.utc).date().isoformat()
    staging = root / "data" / row["fetcher_id"] / "runs" / date / ("." + row["run_id"])
    if staging.is_dir() and not (staging / "CHECKSUMS.sha256").exists():
        (staging / "README.md").write_text(
            "# Interrupted run\n\nThese files may be incomplete. No candidate batch was published.\n",
            encoding="utf-8")
        write_checksums(staging)


def publish_pending(db, home, history):
    # Committed template state and the pointer to the sealed batch are atomic.
    # A crash after commit can only replay publication of the same directory.
    for (relative,) in db.execute("SELECT directory FROM pending_exports").fetchall():
        directory = home / relative
        staging = directory.with_name("." + directory.name)
        if not directory.exists():
            staging.rename(directory)
        manifest = json.loads((directory / "manifest.json").read_text(encoding="utf-8"))
        history.finish(manifest, directory)
        with db:
            db.execute("DELETE FROM pending_exports WHERE directory=?", (relative,))


def recover_interrupted(history, row):
    """Only an unlocked instance can be marked interrupted after restart."""
    home = history.root / "data" / row["fetcher_id"]
    try:
        with instance_lock(home):
            history.record_outcome(row["fetcher_id"], row["scheduled_at"], int(time.time()),
                                   "failed", "interrupted before scheduler restart")
            preserve_interrupted(history.root, row)
    except AlreadyRunning:
        return False
    return True


def collect(instance, manifest, staging, transport, config, sleep, db, deadline):
    template = instance.build()
    with db:
        template.initialize(db)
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
    pages = Pages(staging, config, client_type=client_type, transport=transport, sleep=sleep, deadline=deadline)
    attempts = pages.attempts
    try:
        if "window" in manifest:
            bounds = manifest["window"]
            candidates, windows = template.fetch(bounds["end"], pages, start=bounds["start"])
        else:
            candidates, windows = template.fetch(manifest["scheduled_at"] or manifest["started_at"], pages)
    finally:
        manifest.update(attempts=attempts, requests=sum(a["sent"] for a in attempts),
                        failed_attempts=sum(a["sent"] and a["outcome"] != "ok" for a in attempts))
    states = {window["status"] for window in windows}
    status = "partial"
    if not states or states == {"complete"}:
        status = "complete"
    elif states == {"failed"}:
        status = "failed"
    errors = [error for attempt in attempts for error in attempt["errors"]]
    errors.extend(w["error"] for w in windows if w.get("error"))
    manifest.update(status=status, windows=windows,
                    error=errors[-1] if errors and status != "complete" else None)
    new = template.select_new(db, candidates)
    seal(staging, manifest, candidates, new)
    return template, new


def run_instance(root: Path, instance, scheduled=None, *, transport=None, config=None,
                 sleep=time.sleep, deadline=None, run_id=None, window=None):
    if not instance.enabled:
        raise ValueError("instance is disabled")
    if window is not None and (scheduled is not None or instance.template == "evocalrank"
                               or not 0 < window[0] < window[1]):
        raise ValueError("expected a manual video listing window with positive ordered bounds")
    history = History(root)
    if run_id is None:
        started = int(time.time())
        run_id = uuid.uuid4().hex
        history.start(instance.name, run_id, started, scheduled)
    else:
        reserved = history.show(uuid.UUID(run_id).hex)
        if (scheduled is None or reserved["status"] != "running" or reserved["run_id"] != run_id
                or reserved["scheduled_at"] != scheduled or reserved["fetcher_id"] != instance.name):
            raise ValueError("invalid scheduler reservation")
        started = reserved["started_at"]
    owner = dict(fetcher_id=instance.name, template=instance.template)
    home = root / "data" / instance.name
    date = datetime.fromtimestamp(started, timezone.utc).date().isoformat()
    directory = home / "runs" / date / run_id
    staging = directory.with_name("." + run_id)
    manifest = dict(owner, run_id=run_id, scheduled_at=scheduled, started_at=started,
                    config_sha256=instance.digest, params=instance.params,
                    requests=0, failed_attempts=0, windows=[], attempts=[], error=None)
    if window is not None:
        manifest["window"] = dict(start=window[0], end=window[1])
    try:
        with runtime(root / "data", owner), closing(sqlite3.connect(home / "state.sqlite")) as db:
            db.execute("CREATE TABLE IF NOT EXISTS pending_exports (directory TEXT PRIMARY KEY)")
            publish_pending(db, home, history)
            template, new = collect(instance, manifest, staging, transport, config, sleep, db, deadline)
            with db:
                template.on_exported(db, run_id, new)
                db.execute("INSERT INTO pending_exports VALUES (?)",
                           (str(directory.relative_to(home)),))
            publish_pending(db, home, history)
            return manifest
    except KeyboardInterrupt:
        now = int(time.time())
        history.interrupted(run_id, now, manifest["requests"], manifest["failed_attempts"])
        if staging.is_dir() and not (staging / "CHECKSUMS.sha256").exists():
            manifest.update(status="failed", error="interrupted", finished_at=now)
            (staging / "manifest.json").write_text(canonical_json(manifest) + "\n", encoding="utf-8")
            preserve_interrupted(root, manifest)
        raise
    except AlreadyRunning:
        manifest.update(status="skipped", error="instance already running")
    except (OSError, ValueError, sqlite3.Error) as exc:
        # Do not replace a sealed batch if only publication or indexing failed.
        if directory.exists() or (staging / "CHECKSUMS.sha256").exists():
            raise
        manifest.update(status="failed", error=str(exc))
    seal(staging, manifest, {}, {})
    staging.rename(directory)
    history.finish(manifest, directory)
    return manifest
