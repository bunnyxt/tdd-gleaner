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
        self.rolling_pages = params.get("pages", 2)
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

    def _sample(self, start, end, pages, hours, interval_seconds):
        target = {"keyword": self.keyword, "search_api": "wbi"}
        backfill = hours is None
        limit = self.pages if backfill else self.rolling_pages
        # Keep the original search bounds on every page. A narrower WBI
        # query can return a different set of results for the same dates.
        cutoff = None
        if not backfill and interval_seconds is not None:
            cutoff = max(start, end - interval_seconds)
        hits = {}
        first = len(pages.attempts)
        status = "complete"
        error = None
        pagination = None
        oldest = None
        for page in range(1, limit + 1):
            done = pages.fetch(target, page, start, end, hours, hits)
            record = pages.attempts[-1]
            if record["errors"]:
                if backfill and can_continue_backfill(record):
                    status = "partial"
                    continue
                status = "partial" if hits or page > 1 else "failed"
                break
            current = record["size"], record["total"]
            if pagination is not None and current != pagination:
                status, error = "partial", "search pagination changed"
                break
            pagination = current
            if backfill:
                if record["filtered"]:
                    status, error = "partial", "search window mismatch"
                if done:
                    break
                continue

            # An entirely out-of-window sample cannot establish an empty result.
            if record["filtered"] and record["filtered"] == record["received"]:
                status, error = "partial", "search window mismatch"
                break
            if cutoff is None or not record["received"]:
                break
            if not record["descending"] or (oldest is not None and record["newest"] > oldest):
                status, error = "partial", "search results out of order"
            oldest = record["oldest"]
            # Include all posts in the boundary second, even across pages.
            if done or (status == "complete" and not record["filtered"] and oldest < cutoff):
                break
        else:
            status, error = "partial", "search page limit reached"

        sent = [a for a in pages.attempts[first:] if a["sent"]]
        window = dict(start=start, end=end, lookback_hours=hours, status=status,
                      unique_count=len(hits) if status != "failed" else None,
                      more_pages=record.get("more_pages"), pages=len({a["page"] for a in sent}),
                      attempts=len(sent))
        if cutoff is not None:
            window["pagination_cutoff"] = cutoff
        if error:
            window["error"] = error
        return hits, window

    def fetch(self, end: int, pages, *, start=None, interval_seconds=None):
        """Sample each lookback to the planned boundary or traverse an explicit window."""
        if start is None and interval_seconds is not None:
            if type(interval_seconds) is not int or interval_seconds < 1:
                raise ValueError("interval_seconds must be a positive integer")
        bounds = [(start, None)] if start is not None else [
            (end - hours * 3600, hours) for hours in self.lookback_hours
        ]
        if any(not 0 < lower < end for lower, _ in bounds):
            raise ValueError("expected a positive publication window")
        windows, candidates = [], {}
        for lower, hours in bounds:
            hits, window = self._sample(lower, end, pages, hours, interval_seconds)
            windows.append(window)
            # A missing earlier sample makes the incremental contribution unknown.
            window["added_count"] = None
            if all(w["status"] == "complete" for w in windows):
                window["added_count"] = len(hits.keys() - candidates.keys())
            for aid, origins in hits.items():
                for origin in origins:
                    origin.update(lookback_hours=hours, start=lower, end=end)
                candidates.setdefault(aid, []).extend(origins)
        return candidates, windows
