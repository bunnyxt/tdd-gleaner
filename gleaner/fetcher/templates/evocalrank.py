"""Discover weekly ranking issues and collect explicitly requested backfills."""

import re
from datetime import date, datetime, timezone

from ...util import parse_aid
from .exports import ExportedAids
from .submission import with_origins


SECTIONS = {
    "main_rank", "second_rank", "super_hit", "pick_up", "oth_pickup",
    "Vocaloid_pick_up", "history-1-year", "history-10-year", "ed", "op",
}


def expected_issue(end: int) -> int:
    """Estimate the weekly issue at the run cutoff, independent of host time."""
    # The nominal slot is Sunday 08:00 UTC+8 (00:00 UTC). The calendar
    # origin defines the numbering only. Publication can be delayed.
    day = datetime.fromtimestamp(end, timezone.utc).date()
    return 1 + (day - date(2012, 8, 12)).days // 7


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
        if not isinstance(params, dict) or params.keys() - {"issues", "discover_latest"}:
            raise ValueError("unexpected evocalrank parameters")
        self.discover_latest = params.get("discover_latest", False)
        if type(self.discover_latest) is not bool:
            raise ValueError("discover_latest must be a boolean")
        issues = params.get("issues", [])
        if (not isinstance(issues, list) or (not issues and not self.discover_latest)
                or any(type(i) is not int or not 0 < i < 2**31 for i in issues)
                or len(set(issues)) != len(issues)):
            raise ValueError("enable discover_latest or supply distinct positive issue numbers")
        self.issues = tuple(issues)
        self.known_issues = set()
        self.completed = set()

    def submission(self, run, candidates):
        return with_origins(run, candidates, override="force_include")

    def initialize(self, db, instance_id: str):
        rows = db.execute("SELECT issue FROM evocalrank_issue WHERE instance_id = %s", (instance_id,))
        self.known_issues = {row["issue"] for row in rows}

    def export(self, db, instance_id: str, run_id: str, candidates: dict) -> dict:
        new = super().export(db, instance_id, run_id, candidates)
        # A complete issue may contain only aids exported by earlier runs.
        if self.completed:
            db.execute("""
                INSERT INTO evocalrank_issue (instance_id, issue, completed_run_id)
                SELECT %s, issue, %s FROM unnest(%s::integer[]) AS issues(issue)
                ON CONFLICT (instance_id, issue) DO NOTHING
            """, (instance_id, run_id, sorted(self.completed)))
        return new

    def fetch(self, end: int, pages):
        """Keep all appearances, irrespective of the publication dates of ranked videos."""
        self.completed.clear()
        candidates, windows = {}, []
        issues = self.issues
        if self.discover_latest:
            expected = expected_issue(end)
            if expected < 1:
                raise ValueError("cutoff predates the ranking calendar")
            # Overlap one week so a late release survives a calendar rollover.
            recent = (expected, expected - 1) if expected > 1 else (expected,)
            issues = tuple(dict.fromkeys(recent + issues))
        for issue in issues:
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
            if self.discover_latest:
                windows[-1]["expected_issue"] = expected
        return candidates, windows
