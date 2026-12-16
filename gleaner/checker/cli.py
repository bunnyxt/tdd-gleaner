"""Command line for the checker: start the service, try one video, print DDL."""

import argparse
import json
import logging
import os
import signal
import sys
import threading
from importlib.resources import files
from pathlib import Path

from ..util import parse_aid
from .config import ConfigError, load

KEY_ENV = "TYPESAFE_API_KEY"


def schema_sql(schema: str) -> str:
    """The checker DDL as one transaction, for an operator to review and run."""
    ident = '"' + schema.replace('"', '""') + '"'
    body = files(__package__).joinpath("schema.sql").read_text("utf-8")
    return (f"BEGIN;\nCREATE SCHEMA {ident};\nSET LOCAL search_path TO {ident};\n\n{body}\nCOMMIT;\n")


def api_key(config) -> str:
    key = os.environ.get(KEY_ENV)
    if not key and config.credentials:
        try:
            data = json.loads(Path(config.credentials).read_text(encoding="utf-8"))
        except (OSError, ValueError):
            raise ConfigError("cannot read the credentials file") from None
        key = data.get("jev") if isinstance(data, dict) else None
    if not isinstance(key, str) or not key:
        raise ConfigError(f"no model key: set {KEY_ENV} or point 'credentials' at a file with a 'jev' entry")
    return key


def parser(prog):
    cli = argparse.ArgumentParser(prog=f"{prog} checker", description="Judge videos and send include/untrack messages.")
    cli.add_argument("--config", help="private checker configuration (or GLEANER_CHECKER_CONFIG)")
    commands = cli.add_subparsers(dest="command", required=True)
    start = commands.add_parser("start", help="run the API, workers and emitter (the only command with effects)")
    start.add_argument("--no-emit", action="store_true", help="record decisions but do not write messages")
    start.add_argument("--threads", type=int, help="worker threads (default from the configuration)")
    start.add_argument("--host", help="listen address (default from the configuration)")
    start.add_argument("--port", type=int, help="listen port (default from the configuration)")
    start.add_argument("--log-level", default="INFO")
    shadow = commands.add_parser("shadow", help="fetch and judge one video; print the result; change nothing")
    shadow.add_argument("aid")
    shadow.add_argument("metadata", nargs="?", help="optional JSON object, echoed only")
    schema = commands.add_parser("schema", help="print the schema DDL for review; does not connect")
    schema.add_argument("--schema", help="schema name (default from the configuration, else tdd_gleaner)")
    return cli


def cmd_shadow(args) -> int:
    from ..service import BilibiliService
    from .pipeline import AttemptLog, RateLimited, fetch_snapshot, judge

    config = load(args.config)
    aid = parse_aid(args.aid)
    metadata = json.loads(args.metadata) if args.metadata else {}
    if not isinstance(metadata, dict):
        raise ValueError("metadata: expected a JSON object")
    log = AttemptLog()
    service = BilibiliService(json.loads(config.bilibili.read_text(encoding="utf-8")), on_attempt=log)
    try:
        snapshot = fetch_snapshot(service, log, aid)
    except RateLimited as exc:
        print(f"error: rate limited ({exc})", file=sys.stderr)
        return 3
    out = {"aid": aid, "metadata": metadata, "checker": config.checker.name,
           "snapshot": {"status": snapshot.status, "attempts": snapshot.attempts, "error": snapshot.error,
                        "input_text": snapshot.input_text}}
    if snapshot.status == "ok":
        j = judge(config.checker, api_key(config), snapshot.input_text)
        out["judgment"] = {"status": j.status, "probabilities": j.probabilities, "returned_model": j.returned_model,
                           "input_tokens": j.input_tokens, "latency_ms": j.latency_ms, "error": j.error}
        if j.status == "ok":
            out["verdicts"] = {key: {"policy": p.name, "rule": p.rule,
                                     "result": ("include" if p.verdict(j.probabilities) else "reject")
                                     if p.type == "include" else ("untrack" if p.verdict(j.probabilities) else "keep")}
                               for key, p in config.policies.items()}
    print(json.dumps(out, ensure_ascii=False, indent=2))
    return 0


def cmd_start(args) -> int:
    from .api import make_server
    from .service import Runtime

    logging.basicConfig(level=args.log_level.upper(), format="%(asctime)s %(levelname)s %(name)s %(message)s")
    config = load(args.config)
    runtime = Runtime(config, api_key(config), emit=not args.no_emit, threads=args.threads)
    server = make_server(runtime, args.host or config.listen_host, args.port or config.listen_port)
    stopping = threading.Event()

    def stop(signum, frame):
        if not stopping.is_set():
            stopping.set()
            threading.Thread(target=server.shutdown, daemon=True).start()

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    runtime.start()
    logging.getLogger("gleaner.checker").info(
        "listening on %s:%d with %d workers, emit=%s", *server.server_address[:2], runtime.threads, not args.no_emit)
    try:
        server.serve_forever()
    finally:
        server.server_close()
        runtime.shutdown()
    return 0


def main(argv, prog="tdd-gl") -> int:
    args = parser(prog).parse_args(argv)
    try:
        if args.command == "schema":
            name = args.schema
            if not name:
                try:
                    name = load(args.config).schema
                except ConfigError:
                    name = "tdd_gleaner"
            sys.stdout.write(schema_sql(name))
            return 0
        if args.command == "shadow":
            return cmd_shadow(args)
        return cmd_start(args)
    except (ConfigError, ValueError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
