"""Command line for the checker: start the service, or try one video."""

import argparse
import json
import logging
import os
import signal
import sys
import threading
from pathlib import Path

from ..util import parse_aid
from .config import ConfigError, load

KEY_ENV = "TYPESAFE_API_KEY"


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
    start.add_argument("--log-level", default="INFO")
    shadow = commands.add_parser("shadow", help="fetch and judge one video; print the result; change nothing")
    shadow.add_argument("aid")
    shadow.add_argument("--mode", choices=("new", "stock"), help="choose one policy and its checker")
    return cli


def cmd_shadow(args) -> int:
    from ..service import BilibiliService
    from .pipeline import AttemptLog, ProviderStop, fetch_snapshot, judge
    from .proxy import ProxyUnavailable

    config = load(args.config)
    aid = parse_aid(args.aid)
    mode = args.mode or ("new" if config.new_checker else None)
    checker = config.new_checker if mode == "new" and config.new_checker else config.checker
    policies = {mode: config.policies[mode]} if mode else config.policies
    log = AttemptLog()
    service = BilibiliService(json.loads(config.bilibili.read_text(encoding="utf-8")), on_attempt=log)
    snapshot = fetch_snapshot(service, log, aid)
    if snapshot.rate_limited:
        print(f"error: rate limited ({snapshot.error})", file=sys.stderr)
        return 3
    out = {"aid": aid, "checker": checker.name,
           "snapshot": {"status": snapshot.status, "attempts": snapshot.attempts, "error": snapshot.error,
                        "input_text": snapshot.input_text}}
    if snapshot.status == "ok":
        kwargs = {}
        if checker.model_proxy:
            from .proxy import socks_transport
            kwargs["transport"] = socks_transport(checker.model_proxy)
        try:
            j = judge(checker, api_key(config), snapshot.input_text, **kwargs)
        except ProviderStop as exc:
            print(f"error: the model provider refused ({exc})", file=sys.stderr)
            return 4
        except ProxyUnavailable as exc:
            print(f"error: the model proxy is unavailable ({exc})", file=sys.stderr)
            return 4
        out["judgment"] = {"status": j.status, "probabilities": j.probabilities, "returned_model": j.returned_model,
                           "input_tokens": j.input_tokens, "latency_ms": j.latency_ms, "error": j.error}
        if j.status == "ok":
            out["verdicts"] = {key: {"policy": p.name, "rule": p.rule,
                                     "result": ("include" if p.verdict(j.probabilities) else "reject")
                                     if p.type == "include" else ("untrack" if p.verdict(j.probabilities) else "keep")}
                               for key, p in policies.items()}
    print(json.dumps(out, ensure_ascii=False, indent=2))
    return 0


def cmd_start(args) -> int:
    from .api import make_server
    from .runtime import Runtime

    logging.basicConfig(level=args.log_level.upper(), format="%(asctime)s %(levelname)s %(name)s %(message)s")
    config = load(args.config)
    runtime = Runtime(config, api_key(config), emit=not args.no_emit)
    server = make_server(runtime, config.listen_host, config.listen_port)
    stopping = threading.Event()

    def stop(signum, frame):
        if not stopping.is_set():
            stopping.set()
            threading.Thread(target=server.shutdown, daemon=True).start()

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    logger = logging.getLogger("gleaner.checker")
    for mode, policy in config.policies.items():
        spec, checker_id = runtime.ctx.checker_for(runtime.ctx.policy_ids[policy.name])
        logger.info("%s policy=%s checker_id=%s model=%s questions_sha256=%s",
                    mode, policy.name, checker_id, spec.model, spec.questions_sha256)
    runtime.start()
    logger.info(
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
        if args.command == "shadow":
            return cmd_shadow(args)
        return cmd_start(args)
    except (ConfigError, ValueError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
