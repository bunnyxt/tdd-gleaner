"""Rolling WBI samples and paginated backfills with one per-keyword export state."""

import sqlite3

from .exports import ExportedAids
from .listings import can_continue_backfill


class RecentKeyword(ExportedAids):
    default_timeout_seconds = 240

    def __init__(self, params):
        allowed = {"keyword", "lookback_hours", "pages"}
        if not isinstance(params, dict) or params.keys() - allowed:
            raise ValueError("unexpected recent-keyword parameters")
        self.keyword = params.get("keyword")
        if (not isinstance(self.keyword, str) or not self.keyword.strip()
                or self.keyword != self.keyword.strip() or self.keyword.strip("\ufeff") != self.keyword
                or len(self.keyword.encode("utf-16-le")) > 200):
            raise ValueError("expected one keyword of at most 100 UTF-16 units")
        hours = params.get("lookback_hours")
        if not isinstance(hours, list) or not hours or any(type(h) is not int or h <= 0 for h in hours):
            raise ValueError("lookback_hours must be a nonempty list of positive integers")
        self.lookback_hours = tuple(hours)
        self.pages = params.get("pages", 10)
        if type(self.pages) is not int or self.pages < 1:
            raise ValueError("pages must be a positive integer")

    def initialize(self, db: sqlite3.Connection):
        db.execute("""CREATE TABLE IF NOT EXISTS recent_keyword (
            id INTEGER PRIMARY KEY CHECK (id = 1),
            keyword TEXT NOT NULL
        )""")
        db.execute("INSERT OR IGNORE INTO recent_keyword VALUES (1, ?)", (self.keyword,))
        if db.execute("SELECT keyword FROM recent_keyword WHERE id = 1").fetchone()[0] != self.keyword:
            raise ValueError("instance already bound to another keyword")
        super().initialize(db)

    def fetch(self, end: int, pages, *, start=None):
        """Use one page per lookback or traverse a single explicit interval."""
        bounds = [(start, None)] if start is not None else [
            (end - hours * 3600, hours) for hours in self.lookback_hours
        ]
        if any(not 0 < lower < end for lower, _ in bounds):
            raise ValueError("expected a positive publication window")
        windows, candidates = [], {}
        target = {"keyword": self.keyword, "search_api": "wbi"}
        for lower, hours in bounds:
            hits = {}
            first = len(pages.attempts)
            status = "complete"
            error = None
            for page in range(1, self.pages + 1):
                done = pages.fetch(target, page, lower, end, hours, hits)
                record = pages.attempts[-1]
                if record["errors"]:
                    if hours is None and can_continue_backfill(record):
                        status = "partial"
                        continue
                    status = "partial" if hits or page > 1 else "failed"
                    break
                if hours is None and record["filtered"]:
                    # Keep looking for valid rows even if the server ignored the bounds.
                    status, error = "partial", "search window mismatch"
                if done:
                    break
            else:
                status, error = "partial", "search page limit reached"
            # A missing earlier sample makes the incremental contribution unknown.
            added_count = None
            if status == "complete" and all(w["status"] == "complete" for w in windows):
                added_count = len(hits.keys() - candidates.keys())
            windows.append(dict(
                start=lower, end=end, lookback_hours=hours, status=status,
                unique_count=len(hits) if status != "failed" else None,
                added_count=added_count, more_pages=record.get("more_pages"),
                attempts=sum(a["sent"] for a in pages.attempts[first:]),
            ))
            if error:
                windows[-1]["error"] = error
            for aid, origins in hits.items():
                for origin in origins:
                    origin.update(lookback_hours=hours, start=lower, end=end)
                candidates.setdefault(aid, []).extend(origins)
        return candidates, windows
