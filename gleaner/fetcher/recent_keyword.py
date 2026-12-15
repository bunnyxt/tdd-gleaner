"""First-page WBI keyword samples with independent, per-instance export state."""

import sqlite3
import time
from pathlib import Path

from ..discover import fetch_page


class RecentKeyword:
    def __init__(self, params):
        allowed = {"keyword", "lookback_hours", "retries", "delay_seconds"}
        if not isinstance(params, dict) or params.keys() - allowed:
            raise ValueError("unexpected recent-keyword parameters")
        self.keyword = params.get("keyword")
        if (not isinstance(self.keyword, str) or not self.keyword.strip()
                or self.keyword != self.keyword.strip()
                or len(self.keyword.encode("utf-16-le")) > 200):
            raise ValueError("expected one keyword of at most 100 UTF-16 units")
        hours = params.get("lookback_hours")
        if not isinstance(hours, list) or not hours or any(type(h) is not int or h <= 0 for h in hours):
            raise ValueError("lookback_hours must be a nonempty list of positive integers")
        self.lookback_hours = tuple(hours)
        self.retries = params.get("retries", 3)
        self.delay_seconds = params.get("delay_seconds", 3)
        if type(self.retries) is not int or self.retries < 0:
            raise ValueError("retries must be a nonnegative integer")
        if type(self.delay_seconds) is not int or self.delay_seconds < 2:
            raise ValueError("delay_seconds must be an integer of at least 2")

    def initialize(self, db: sqlite3.Connection):
        db.execute("""CREATE TABLE IF NOT EXISTS recent_keyword (
            id INTEGER PRIMARY KEY CHECK (id = 1),
            keyword TEXT NOT NULL
        )""")
        db.execute("INSERT OR IGNORE INTO recent_keyword VALUES (1, ?)", (self.keyword,))
        if db.execute("SELECT keyword FROM recent_keyword WHERE id = 1").fetchone()[0] != self.keyword:
            raise ValueError("instance already bound to another keyword")
        db.execute("""CREATE TABLE IF NOT EXISTS recent_exports (
            aid TEXT PRIMARY KEY NOT NULL,
            run_id TEXT NOT NULL
        )""")

    def select_new(self, db: sqlite3.Connection, candidates: dict) -> dict:
        lookup = "SELECT 1 FROM recent_exports WHERE aid = ?"
        return {aid: origins for aid, origins in candidates.items()
                if db.execute(lookup, (aid,)).fetchone() is None}

    def on_exported(self, db: sqlite3.Connection, run_id: str, new: dict):
        """The runner controls the transaction and may replay a sealed file."""
        db.executemany(
            "INSERT INTO recent_exports (aid, run_id) VALUES (?, ?) ON CONFLICT(aid) DO NOTHING",
            ((aid, run_id) for aid in new),
        )

    def fetch(self, directory: Path, end: int, transport, user_agents: list, sleep=time.sleep):
        """Sample every configured window against a common, exclusive cutoff."""
        if type(end) is not int or end <= max(self.lookback_hours) * 3600:
            raise ValueError("window must start after the Unix epoch")
        if not user_agents:
            raise ValueError("expected at least one user agent")
        attempts, windows, candidates = [], [], {}
        target = {"keyword": self.keyword, "search_api": "wbi"}
        for index, hours in enumerate(self.lookback_hours):
            start = end - hours * 3600
            agent = user_agents[index % len(user_agents)]
            hits = {}
            for retry in range(self.retries + 1):
                sleep(self.delay_seconds * (1 + retry))
                fetch_page(directory, attempts, target, 1, start, end, agent, transport, hits)
                record = attempts[-1]
                record.update(retry=retry, lookback_hours=hours)
                if not record.get("timed_out") and record.get("status") not in (502, 504):
                    break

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
                added_count=added_count, more_pages=more_pages, attempts=retry + 1,
            ))
            for aid, origins in hits.items():
                for origin in origins:
                    origin.update(lookback_hours=hours, start=start, end=end)
                candidates.setdefault(aid, []).extend(origins)
        return candidates, attempts, windows
