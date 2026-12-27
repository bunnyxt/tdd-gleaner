"""Command line for registered instances and schedule history."""

import argparse
import csv
import json
import os
import re
import signal
import sys
import time
from dataclasses import asdict, replace
from pathlib import Path
from zoneinfo import ZoneInfoNotFoundError

from ..util import private_directory
from .config import BUNDLED, instances, scheduled_instance
from .execution.runner import run_instance
from .scheduling.history import History
from .scheduling.schedule import DEFAULT_ZONE, planned_interval, ticks
from .scheduling.scheduler import KILL_GRACE, start
from .uploader_registry import generate


OFFLINE = ("list", "validate", "build-uploaders", "filter-uploaders")


def interval(value):
    match = re.fullmatch(r"([1-9][0-9]*)([mhd])", value)
    if not match:
        raise ValueError("expected a duration such as 30m, 24h or 7d")
    return int(match[1]) * {"m": 60, "h": 3600, "d": 86400}[match[2]]


def parser(prog):
    cli = argparse.ArgumentParser(prog=f"{prog} fetcher")
    cli.add_argument("--root", default=os.environ.get("GLEANER_FETCHER_ROOT"),
                     help="runtime for locks and logs (or GLEANER_FETCHER_ROOT), optional for offline commands")
    commands = cli.add_subparsers(dest="command", required=True)
    listing = commands.add_parser("list", help="list registered instances and upcoming slots")
    validate = commands.add_parser("validate", help="check the registry and template parameters")
    validate.add_argument("id", nargs="?", metavar="instance_id")
    for verb, help_text in (("build-uploaders", "build uploader YAML from a tiered CSV"),
                            ("filter-uploaders", "filter an uploader plan without scheduling it")):
        command = commands.add_parser(verb, help=help_text)
        command.add_argument("source", type=Path, help="uploader CSV")
        command.add_argument("output", type=Path, help="new output directory")
    run = commands.add_parser("run", help="run one instance once")
    run.add_argument("id", metavar="instance_id")
    run.add_argument("--start", type=int, help="inclusive publication time in Unix seconds (requires --end)")
    run.add_argument("--end", type=int, help="exclusive publication time in Unix seconds (requires --start)")
    run.add_argument("--pages", type=int, help="page budget for a manual uploader window only")
    run.add_argument("--scheduled-at", type=int, help=argparse.SUPPRESS)
    run.add_argument("--deadline", type=int, help=argparse.SUPPRESS)
    run.add_argument("--schedule-sha256", help=argparse.SUPPRESS)
    run.add_argument("--run-id", help=argparse.SUPPRESS)
    run.add_argument("--config-file", help=argparse.SUPPRESS)
    scheduler = commands.add_parser("start", help="run the foreground scheduler until stopped")
    for command in (listing, run, scheduler):
        command.add_argument("--timezone", default=DEFAULT_ZONE, help="cron time zone (default: %(default)s)")
    scheduler.add_argument("--hours", type=int, help="stop scheduling after this many hours")
    for verb in ("history", "status"):
        query = commands.add_parser(verb)
        query.add_argument("id", nargs="?", metavar="instance_id", help="instance ID")
        query.add_argument("--since", default="24h")
        if verb == "history":
            query.add_argument("--issues", action="store_true")
    commands.add_parser("show").add_argument("run_id")
    commands.add_parser("trace").add_argument("aid")
    return cli


def manual_window(args, template):
    if args.start is None and args.end is None:
        return None
    if args.start is None or args.end is None:
        raise ValueError("provide --start and --end together")
    if not 0 < args.start < args.end:
        raise ValueError("expected positive Unix seconds with --start before --end")
    if any(v is not None for v in (args.scheduled_at, args.deadline, args.run_id,
                                   args.schedule_sha256, args.config_file)):
        raise ValueError("--start and --end cannot be used with a scheduled run")
    if template not in ("recent-keyword", "recent-uploader"):
        raise ValueError(f"{template} does not support --start and --end")
    return args.start, args.end


def execute(root, args):
    command = args.command
    if command in ("build-uploaders", "filter-uploaders"):
        return generate(args.source, args.output, BUNDLED, build=command == "build-uploaders")
    if command in ("list", "validate"):
        registered = instances(getattr(args, "id", None))
        now = int(time.time())
        rows = []
        for instance in registered.values():
            row = asdict(instance)
            if command == "list":
                row["next_scheduled_at"] = (next(ticks(instance.schedule, args.timezone, now, instance.instance_id))
                                            if instance.enabled else None)
            rows.append(row)
        return rows
    if command in ("run", "start"):
        # An upgrade must not silently switch a running installation to another roster.
        for folder in (root / "fetchers", root / "instances"):
            if folder.exists() or folder.is_symlink():
                raise ValueError(f"runtime registry {folder.name}/ is unsupported. "
                                 "Move it outside the runtime and verify the bundled instances.")
        if any((root / name).exists() for name in ("schedule-history.sqlite", "uploader-state.sqlite")):
            raise ValueError("legacy SQLite runtime: preserve it and use a separate root for PostgreSQL")
    if command == "run":
        if args.config_file:
            if not args.run_id or args.scheduled_at is None or not args.schedule_sha256:
                raise ValueError("missing scheduler reservation")
            instance = scheduled_instance(args.id, args.config_file, os.environ.get("GLEANER_SCHEDULED_INSTANCE"))
        else:
            instance = instances(args.id)[args.id]
        window = manual_window(args, instance.template)
        if args.pages is not None:
            if window is None or args.pages < 1:
                raise ValueError("--pages requires a positive integer and both --start and --end")
            if instance.template != "recent-uploader":
                raise ValueError("--pages only applies to manual uploader windows")
            instance = replace(instance, params=dict(instance.params, pages=args.pages))
        if args.schedule_sha256 and args.schedule_sha256 != instance.schedule_digest:
            raise ValueError(f"restart the scheduler to apply scheduling changes for {args.id}")
        cadence = None
        if window is None and instance.template in ("recent-keyword", "recent-uploader"):
            cutoff = args.scheduled_at or int(time.time())
            cadence = planned_interval(instance.schedule, args.timezone, cutoff)
        result = run_instance(root, instance, args.scheduled_at, deadline=args.deadline,
                              run_id=args.run_id, window=window, interval_seconds=cadence, zone=args.timezone)
        return {k: v for k, v in result.items() if k not in ("attempts", "params")}
    if command == "start":
        return start(root, args.hours, args.timezone)
    history = History(root)
    if command == "show":
        return history.show(args.run_id)
    if command == "trace":
        return history.trace(args.aid)
    now = int(time.time()) + 1
    since = now - interval(args.since)
    if command == "status":
        return history.status(args.id, since, now)
    rows = history.history(args.id, since, now)
    if args.issues:
        rows = [r for r in rows if r["status"] not in ("complete", "running", "pending")
                or r.get("delivery_failed") or r.get("delivery_pending")]
    return rows


def main(argv=None, *, prog="tdd-gl"):
    args = parser(prog).parse_args(argv)
    previous_mask = os.umask(0o077)
    supervised = args.command == "run" and args.run_id and args.deadline
    try:
        root = None
        if args.command not in OFFLINE:
            if not args.root:
                raise ValueError("set GLEANER_FETCHER_ROOT or pass --root before the subcommand")
            root = private_directory(args.root)
        if supervised:
            # Bound a child even if its scheduler dies while it holds the lock.
            # The parent normally terminates the process group well before this.
            signal.alarm(max(1, args.deadline - int(time.time()) + KILL_GRACE + 15))
        if root is None:
            result = execute(root, args)
        else:
            from psycopg import Error
            try:
                result = execute(root, args)
            except Error as exc:
                # Database messages can contain connection details and complete rows.
                raise ValueError(f"Fetcher database error ({type(exc).__name__})") from None
        print(json.dumps(result, ensure_ascii=False), flush=True)
        if args.command == "run" and result["status"] != "complete":
            return 1
        return 0
    except ModuleNotFoundError as exc:
        if exc.name not in ("yaml", "croniter", "psycopg"):
            raise
        print("Install tdd-gleaner[fetcher] to use discovery.", file=sys.stderr)
        return 2
    except (ValueError, OSError, csv.Error, ZoneInfoNotFoundError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    finally:
        if supervised:
            signal.alarm(0)
        os.umask(previous_mask)
