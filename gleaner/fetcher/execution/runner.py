"""Execute a scheduled runner and publish its logical fetchers in one sealed batch."""

import json
import os
import sqlite3
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

from ...service import BilibiliService, EvocalrankService
from ...util import canonical_json, sha256_file
from ..scheduling.history import History
from .pages import Pages
from .runtime import AlreadyRunning, instance_lock, runtime
from .state import state


def write_rows(path, manifest, rows):
    with path.open("w", encoding="utf-8") as stream:
        for (fetcher_id, aid), origins in rows.items():
            metadata = dict(fetcher_id=fetcher_id, runner_id=manifest["runner_id"],
                            template=manifest["template"], run_id=manifest["run_id"], origins=origins)
            if manifest["template"] == "recent-uploader":
                metadata["mid"] = origins[0]["mid"]
            item = dict(aid=int(aid), metadata=metadata)
            if manifest["template"] == "evocalrank":
                item["force_include"] = True
            print(canonical_json(item), file=stream)


def seal(directory, manifest, candidates, new, raw_hashes=None):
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
        "for each logical fetcher. No items were submitted. Verify with "
        "`shasum -a 256 -c CHECKSUMS.sha256`.\n", encoding="utf-8")
    write_checksums(directory, raw_hashes)


def write_checksums(directory, raw_hashes=None):
    raw_hashes = raw_hashes or {}
    files = sorted(p for p in directory.rglob("*") if p.is_file() and p.name != "CHECKSUMS.sha256")
    with (directory / "CHECKSUMS.sha256").open("w", encoding="utf-8") as checks:
        for path in files:
            print(raw_hashes.get(path) or sha256_file(path), path.relative_to(directory), sep="  ", file=checks)


def preserve_interrupted(root, row):
    """Keep evidence private and unpublished. Never rewrite a sealed batch."""
    date = datetime.fromtimestamp(row["started_at"], timezone.utc).date().isoformat()
    runner_id = row["runner_id"] if "runner_id" in row.keys() else row["fetcher_id"]
    staging = root / "data" / runner_id / "runs" / date / ("." + row["run_id"])
    if staging.is_dir() and not (staging / "CHECKSUMS.sha256").exists():
        (staging / "README.md").write_text(
            "# Interrupted run\n\nThese files may be incomplete. No candidate batch was published.\n",
            encoding="utf-8")
        write_checksums(staging)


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


def outcome(records):
    statuses = {record["status"] for record in records}
    if not statuses or statuses == {"complete"}:
        return "complete"
    return "failed" if statuses == {"failed"} else "partial"


def counts(attempts):
    return dict(requests=sum(a["sent"] for a in attempts),
                failed_attempts=sum(a["sent"] and a["outcome"] != "ok" for a in attempts))


def collect(runner, manifest, staging, transport, config, sleep, db, deadline):
    if runner.template == "evocalrank":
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
    manifest["attempts"] = pages.attempts
    samples = []
    for fetcher in runner.fetchers:
        template = fetcher.build()
        with db:
            template.initialize(db)
        first = len(pages.attempts)
        try:
            if "window" in manifest:
                bounds = manifest["window"]
                hits, windows = template.fetch(bounds["end"], pages, start=bounds["start"])
            else:
                end = manifest["scheduled_at"] or manifest["started_at"]
                if runner.template == "evocalrank":
                    hits, windows = template.fetch(end, pages)
                else:
                    hits, windows = template.fetch(end, pages, interval_seconds=manifest["interval_seconds"])
        finally:
            attempts = pages.attempts[first:]
            for attempt in attempts:
                attempt["fetcher_id"] = fetcher.fetcher_id
            totals = counts(attempts)
            for key, value in totals.items():
                manifest[key] += value
        for window in windows:
            window["fetcher_id"] = fetcher.fetcher_id
        status = outcome(windows)
        errors = [error for attempt in attempts for error in attempt["errors"]]
        errors.extend(w["error"] for w in windows if w.get("error"))
        summary = dict(fetcher_id=fetcher.fetcher_id, status=status, **totals,
                       candidates=None if status == "failed" else len(hits), locally_queued=0,
                       error=errors[-1] if errors and status != "complete" else None)
        manifest["windows"].extend(windows)
        manifest["fetchers"].append(summary)
        samples.append((template, summary, hits))
    manifest["status"] = outcome(manifest["fetchers"])
    manifest["error"] = next((f["error"] for f in reversed(manifest["fetchers"]) if f["error"]), None)
    return samples


def commit_batch(db, relative, staging, manifest, samples):
    # Two runners can finish the same MID concurrently during a handoff.
    # Select and claim exports together, after all network work is done.
    raw_hashes = {p: sha256_file(p) for p in (staging / "raw").glob("*.bin")}
    candidates, outbox = {}, {}
    with db:
        db.execute("BEGIN IMMEDIATE")
        for template, summary, hits in samples:
            key = summary["fetcher_id"]
            new = template.select_new(db, hits)
            template.on_exported(db, manifest["run_id"], new)
            summary["locally_queued"] = len(new)
            candidates.update(((key, aid), origins) for aid, origins in hits.items())
            outbox.update(((key, aid), origins) for aid, origins in new.items())
        seal(staging, manifest, candidates, outbox, raw_hashes)
        db.execute("INSERT INTO pending_exports VALUES (?)", (relative,))


def run_instance(root: Path, instance, scheduled=None, *, transport=None, config=None,
                 sleep=time.sleep, deadline=None, run_id=None, window=None, interval_seconds=None):
    if not instance.enabled:
        raise ValueError("instance is disabled")
    if window is not None and (scheduled is not None or instance.template == "evocalrank"
                               or not 0 < window[0] < window[1]):
        raise ValueError("expected a manual video listing window with positive ordered bounds")
    history = History(root)
    if run_id is None:
        started = int(time.time())
        run_id = uuid.uuid4().hex
        history.start(instance.runner_id, run_id, started, scheduled)
    else:
        reserved = history.show(uuid.UUID(run_id).hex)
        if (scheduled is None or reserved["status"] != "running" or reserved["run_id"] != run_id
                or reserved["scheduled_at"] != scheduled or reserved["runner_id"] != instance.runner_id):
            raise ValueError("invalid scheduler reservation")
        started = reserved["started_at"]
    owner = dict(runner_id=instance.runner_id, template=instance.template)
    if instance.template != "recent-uploader":
        owner["fetcher_id"] = instance.runner_id
    home = history.root / "data" / instance.runner_id
    date = datetime.fromtimestamp(started, timezone.utc).date().isoformat()
    directory = home / "runs" / date / run_id
    staging = directory.with_name("." + run_id)
    manifest = dict(owner, run_id=run_id, scheduled_at=scheduled, started_at=started,
                    config_sha256=instance.digest, params=instance.params,
                    requests=0, failed_attempts=0, windows=[], attempts=[], fetchers=[], error=None)
    if window is not None:
        manifest["window"] = dict(start=window[0], end=window[1])
    elif instance.template in ("recent-keyword", "recent-uploader"):
        manifest["interval_seconds"] = interval_seconds
    try:
        with runtime(history.root / "data", owner), state(history, home, instance.template, directory) as (db, relative):
            samples = collect(instance, manifest, staging, transport, config, sleep, db, deadline)
            commit_batch(db, relative, staging, manifest, samples)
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
    # No batch was committed. Do not index uncommitted samples as exports.
    manifest["fetchers"] = []
    seal(staging, manifest, {}, {})
    staging.rename(directory)
    history.finish(manifest, directory)
    return manifest
