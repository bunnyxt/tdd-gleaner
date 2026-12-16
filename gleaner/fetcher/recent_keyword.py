"""First-page WBI keyword samples with independent, per-instance export state."""

import sqlite3

from .exports import ExportedAids


class RecentKeyword(ExportedAids):
    default_timeout_seconds = 240

    def __init__(self, params):
        if isinstance(params, dict) and params.keys() & {"retries", "delay_seconds"}:
            raise ValueError("move retries and delay_seconds to the service config "
                             "as max_attempts (retries + 1) and delay_seconds")
        allowed = {"keyword", "lookback_hours"}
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

    def initialize(self, db: sqlite3.Connection):
        db.execute("""CREATE TABLE IF NOT EXISTS recent_keyword (
            id INTEGER PRIMARY KEY CHECK (id = 1),
            keyword TEXT NOT NULL
        )""")
        db.execute("INSERT OR IGNORE INTO recent_keyword VALUES (1, ?)", (self.keyword,))
        if db.execute("SELECT keyword FROM recent_keyword WHERE id = 1").fetchone()[0] != self.keyword:
            raise ValueError("instance already bound to another keyword")
        super().initialize(db)

    def fetch(self, end: int, pages):
        """Sample every configured window against a common, exclusive cutoff."""
        if type(end) is not int or end <= max(self.lookback_hours) * 3600:
            raise ValueError("window must start after the Unix epoch")
        windows, candidates = [], {}
        target = {"keyword": self.keyword, "search_api": "wbi"}
        for hours in self.lookback_hours:
            start = end - hours * 3600
            hits = {}
            first = len(pages.attempts)
            pages.fetch(target, 1, start, end, hours, hits)
            record = pages.attempts[-1]

            status = "complete"
            if record["errors"]:
                status = "partial" if hits else "failed"
            more_pages = None
            if "total" in record:
                more_pages = record["total"] > record["size"]
                record["more_pages"] = more_pages
            # A missing earlier sample makes the incremental contribution unknown.
            added_count = None
            if status == "complete" and all(w["status"] == "complete" for w in windows):
                added_count = len(hits.keys() - candidates.keys())
            windows.append(dict(
                start=start, end=end, lookback_hours=hours, status=status,
                unique_count=len(hits) if status != "failed" else None,
                added_count=added_count, more_pages=more_pages,
                attempts=sum(a["sent"] for a in pages.attempts[first:]),
            ))
            for aid, origins in hits.items():
                for origin in origins:
                    origin.update(lookback_hours=hours, start=start, end=end)
                candidates.setdefault(aid, []).extend(origins)
        return candidates, windows
