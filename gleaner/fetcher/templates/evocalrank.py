"""Collect explicitly configured ranking issues, retrying incomplete observations."""

import re
import sqlite3

from ...util import parse_aid
from .exports import ExportedAids


SECTIONS = {
    "main_rank", "second_rank", "super_hit", "pick_up", "oth_pickup",
    "Vocaloid_pick_up", "history-1-year", "history-10-year", "ed", "op",
}


def _ranking(data, issue, record):
    errors = record["errors"]
    if (not isinstance(data, dict) or type(data.get("ranknum")) is not int
            or data["ranknum"] != issue):
        errors.append("issue mismatch")
        return []
    version = str(data.get("version"))
    if version not in ("1.0", "1.2"):
        errors.append("unknown version")
        return []
    date = data.get("pubdate")
    if isinstance(date, list) and len(date) == 1:
        date = date[0]
    if not isinstance(date, str) or not date.strip():
        errors.append("invalid issue date")
        return []
    record["issue_metadata"] = {k: v for k, v in data.items()
                                if k in ("version", "pubdate", "generate_timestamp")
                                or k.startswith("collect_")}
    unknown = [k for k, v in data.items() if isinstance(v, list)
               and k not in SECTIONS | {"thanks_list", "pubdate"}]
    if unknown:
        errors.append("unknown sections")
        record["unknown_sections"] = unknown
    rows = []
    required = {"main_rank", "second_rank", "pick_up", "ed", "op",
                "Vocaloid_pick_up" if version == "1.0" else "oth_pickup"}
    for section in sorted((SECTIONS & data.keys()) | required):
        items = data.get(section)
        if not isinstance(items, list):
            errors.append("invalid section " + section)
            continue
        for pos, item in enumerate(items, 1):
            try:
                avid = item["avid"]
                if not re.fullmatch(r"av[0-9]+", avid, re.I):
                    raise ValueError
                aid = str(parse_aid(avid[2:]))
            except (TypeError, ValueError, KeyError):
                errors.append(f"invalid avid at {section}/{pos}")
                continue
            rows.append((aid, dict(source="evocalrank", issue=issue, section=section,
                                   position=pos, rank=item.get("rank"), avid=avid,
                                   pubdate_raw=item.get("pubdate"))))
    if not rows:
        errors.append("empty issue")
    return rows


class Evocalrank(ExportedAids):
    default_timeout_seconds = 240

    def __init__(self, params):
        if not isinstance(params, dict) or params.keys() != {"issues"}:
            raise ValueError("expected only issues for evocalrank")
        issues = params["issues"]
        if (not isinstance(issues, list) or not issues
                or any(type(i) is not int or i <= 0 for i in issues)
                or len(set(issues)) != len(issues)):
            raise ValueError("issues must be a nonempty list of distinct positive integers")
        self.issues = tuple(issues)
        self.known_issues = set()
        self.completed = set()

    def initialize(self, db: sqlite3.Connection):
        super().initialize(db)
        db.execute("""CREATE TABLE IF NOT EXISTS evocalrank_issues (
            issue TEXT PRIMARY KEY NOT NULL,
            run_id TEXT NOT NULL
        )""")
        self.known_issues = {int(row[0]) for row in db.execute("SELECT issue FROM evocalrank_issues")}

    def on_exported(self, db: sqlite3.Connection, run_id: str, new: dict):
        super().on_exported(db, run_id, new)
        # A complete issue may contain only aids exported by earlier runs.
        db.executemany(
            "INSERT INTO evocalrank_issues (issue, run_id) VALUES (?, ?) ON CONFLICT(issue) DO NOTHING",
            ((str(issue), run_id) for issue in self.completed),
        )

    def fetch(self, end: int, pages):
        """Keep all appearances, irrespective of the publication dates of ranked videos."""
        self.completed.clear()
        candidates, windows = {}, []
        for issue in self.issues:
            if issue in self.known_issues:
                continue
            first = len(pages.attempts)
            data = pages.fetch_issue(issue)
            record = pages.attempts[-1]
            rows = [] if data is None else _ranking(data, issue, record)
            status = "failed"
            if rows:
                if record["errors"]:
                    status = "partial"
                else:
                    status = "complete"
                    self.completed.add(issue)
            for aid, origin in rows:
                origin.update(request=len(pages.attempts), discovered_at=record["discovered_at"])
                candidates.setdefault(aid, []).append(origin)
            windows.append(dict(issue=issue, status=status,
                                attempts=sum(a["sent"] for a in pages.attempts[first:]),
                                unique_count=len({aid for aid, _ in rows}) if rows else None))
        return candidates, windows
