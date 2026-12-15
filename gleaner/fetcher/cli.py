"""Command line for registered discovery instances and bounded trials."""

import argparse
import json
import os
import re
import sqlite3
import sys
import time
from dataclasses import asdict
from zoneinfo import ZoneInfoNotFoundError

from ..store import StoreError, resolve_data_dir
from .config import instances
from .history import History
from .runner import run_instance
from .schedule import apply, trial


def interval(value):
    match = re.fullmatch(r"([1-9][0-9]*)([mhd])", value)
    if not match:
        raise ValueError("expected a duration such as 30m, 24h or 7d")
    return int(match[1]) * {"m": 60, "h": 3600, "d": 86400}[match[2]]


def parser(prog):
    cli = argparse.ArgumentParser(prog=f"{prog} fetcher")
    cli.add_argument("--root", default=os.environ.get("GLEANER_FETCHER_ROOT"),
                     help="private directory containing fetchers/ (or GLEANER_FETCHER_ROOT)")
    commands = cli.add_subparsers(dest="command", required=True)
    commands.add_parser("list", help="list registered instances")
    commands.add_parser("validate", help="check YAML and template parameters").add_argument("id", nargs="?")
    run = commands.add_parser("run", help="run a single instance once")
    run.add_argument("id")
    run.add_argument("--scheduled-at", type=int, help=argparse.SUPPRESS)
    run.add_argument("--config-sha256", help=argparse.SUPPRESS)
    plan = commands.add_parser("apply", help="prepare a finite local cron plan")
    plan.add_argument("--hours", type=int, required=True)
    plan.add_argument("--timezone", default="UTC")
    commands.add_parser("trial", help="run or resume the prepared plan until its original end")
    for verb in ("history", "status"):
        query = commands.add_parser(verb)
        query.add_argument("id", nargs="?")
        query.add_argument("--since", default="24h")
        if verb == "history":
            query.add_argument("--issues", action="store_true")
    commands.add_parser("show").add_argument("run_id")
    commands.add_parser("trace").add_argument("aid")
    return cli


def execute(root, args):
    command = args.command
    if command in ("list", "validate"):
        configs = instances(root, getattr(args, "id", None))
        return [asdict(config) for config in configs.values()]
    if command == "run":
        instance = instances(root, args.id)[args.id]
        if args.config_sha256 and args.config_sha256 != instance.digest:
            raise ValueError("configuration changed since the plan was prepared")
        agents = json.loads(os.environ.get("GLEANER_USER_AGENTS", '["Gleaner/0.1"]'))
        if not isinstance(agents, list) or not agents or not all(
                isinstance(a, str) and a.strip() and a.isascii() and a.isprintable() for a in agents):
            raise ValueError("expected a JSON list of user agents")
        result = run_instance(root, instance, args.scheduled_at, agents=agents)
        return {k: v for k, v in result.items() if k not in ("attempts", "params")}
    if command == "apply":
        return apply(root, args.hours, args.timezone)
    if command == "trial":
        return trial(root)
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
        rows = [r for r in rows if r["status"] not in ("complete", "running", "pending")]
    return rows


def main(argv=None, *, prog="tdd-gl"):
    args = parser(prog).parse_args(argv)
    previous_mask = os.umask(0o077)
    try:
        if not args.root:
            raise ValueError("set GLEANER_FETCHER_ROOT or pass --root before the subcommand")
        result = execute(resolve_data_dir(args.root), args)
        print(json.dumps(result, ensure_ascii=False), flush=True)
        if args.command == "run" and result["status"] != "complete":
            return 1
        return 0
    except ModuleNotFoundError as exc:
        if exc.name not in ("yaml", "croniter"):
            raise
        print("Install tdd-gleaner[fetcher] to load instance schedules.", file=sys.stderr)
        return 2
    except (ValueError, StoreError, OSError, sqlite3.Error, ZoneInfoNotFoundError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    finally:
        os.umask(previous_mask)
