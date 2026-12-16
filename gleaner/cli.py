"""Dispatch commands without loading unrelated tools."""

import argparse
import sys
from pathlib import Path

from . import __version__


def main(argv=None) -> int:
    name = Path(sys.argv[0]).stem
    prog = name if name in ("gleaner", "tdd-gleaner") else "tdd-gl"
    parser = argparse.ArgumentParser(prog=prog, description="Video discovery, checking and evaluation tools.")
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    groups = parser.add_subparsers(dest="group", required=True)
    for group, description in (
        ("fetcher", "Discover videos and inspect scheduled runs."),
        ("checker", "Judge videos, keep the decision archive and send include/untrack messages."),
        ("lab", "Manage experiment data, annotations and model evaluations."),
    ):
        groups.add_parser(group, add_help=False, help=description)

    args, rest = parser.parse_known_args(argv)
    if args.group == "fetcher":
        from .fetcher.cli import main as run
    elif args.group == "checker":
        from .checker.cli import main as run
    else:
        from .lab.cli import main as run
    return run(rest, prog=prog)
