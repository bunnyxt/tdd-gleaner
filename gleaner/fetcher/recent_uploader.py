"""Sample recent uploads for every configured author on each invocation."""

import sqlite3
import time
from pathlib import Path

from ..discover import fetch_page
from ..util import parse_aid
from .exports import ExportedAids


class RecentUploader(ExportedAids):
    def __init__(self, params):
        allowed = {"mids", "lookback_hours", "pages", "retries", "delay_seconds"}
        if not isinstance(params, dict) or params.keys() - allowed:
            raise ValueError("unexpected recent-uploader parameters")
        mids = params.get("mids")
        if not isinstance(mids, list) or not mids:
            raise ValueError("mids must be a nonempty list")
        self.mids = []
        for mid in mids:
            if type(mid) is not int and not (isinstance(mid, str) and mid.isascii() and mid.isdecimal()):
                raise ValueError("expected a positive integer or decimal string for each mid")
            self.mids.append(str(parse_aid(mid)))
        if len(set(self.mids)) != len(self.mids):
            raise ValueError("duplicate mid")
        self.lookback_hours = params.get("lookback_hours", 24)
        self.pages = params.get("pages", 2)
        self.retries = params.get("retries", 3)
        self.delay_seconds = params.get("delay_seconds", 3)
        for name, minimum in (("lookback_hours", 1), ("pages", 1), ("retries", 0), ("delay_seconds", 2)):
            value = getattr(self, name)
            if type(value) is not int or value < minimum:
                raise ValueError(f"{name} must be an integer of at least {minimum}")
        self.known_mids = set()
        self.completed = set()

    def initialize(self, db: sqlite3.Connection):
        super().initialize(db)
        db.execute("""CREATE TABLE IF NOT EXISTS uploader_baselines (
            mid TEXT PRIMARY KEY NOT NULL,
            run_id TEXT NOT NULL
        )""")
        self.known_mids = {row[0] for row in db.execute("SELECT mid FROM uploader_baselines")}

    def on_exported(self, db: sqlite3.Connection, run_id: str, new: dict):
        super().on_exported(db, run_id, new)
        # An empty, fully sampled window also establishes a baseline.
        db.executemany(
            "INSERT INTO uploader_baselines (mid, run_id) VALUES (?, ?) ON CONFLICT(mid) DO NOTHING",
            ((mid, run_id) for mid in self.completed - self.known_mids),
        )

    def _sample(self, directory, mid, start, end, transport, user_agents, sleep, attempts):
        hits = {}
        first = len(attempts)
        status = "partial"
        window_error = None
        sparse_tail = None
        for page in range(1, self.pages + 1):
            agent = user_agents[len(attempts) % len(user_agents)]
            for retry in range(self.retries + 1):
                sleep(self.delay_seconds * (1 + retry))
                done = fetch_page(directory, attempts, {"mid": mid}, page, start, end,
                                  agent, transport, hits)
                record = attempts[-1]
                record.update(retry=retry, lookback_hours=self.lookback_hours)
                if (not record.get("timed_out") and record.get("status") not in (502, 504)
                        and record.get("code") != -504):
                    break

            if record["errors"]:
                if page == 1 and not hits:
                    status = "failed"
                break
            if record.get("short_page"):
                # A sparse page could contain just a pinned older post.
                if page * record["size"] >= record["total"]:
                    record["errors"].append("incomplete final archive page")
                    break
                # A short page that crosses the cutoff needs confirmation.
                # Require multiple older rows in order across the page boundary.
                done = (sparse_tail is not None and record["received"] > 1
                        and record["descending"] and record["newest"] <= sparse_tail)
                if record["descending"] and record["oldest"] < start <= record["newest"]:
                    sparse_tail = record["oldest"]
                else:
                    sparse_tail = None
            elif record.get("descending") and record["oldest"] < start:
                # A full page ordered by upload time has crossed the window.
                # Sparse or pinned, out-of-order pages cannot establish this.
                done = True
            else:
                sparse_tail = None
            if done:
                status = "complete"
                self.completed.add(mid)
                break
        else:
            window_error = "uploader page limit reached"

        baseline = mid not in self.known_mids
        if baseline and status != "complete":
            baseline = None  # Still waiting for the first complete observation.
        window = dict(mid=mid, start=start, end=end, lookback_hours=self.lookback_hours,
                      status=status, baseline=baseline, pages=page, attempts=len(attempts) - first,
                      unique_count=len(hits) if status != "failed" else None)
        if window_error:
            window["error"] = window_error
        return hits, window

    def fetch(self, directory: Path, end: int, transport, user_agents: list, sleep=time.sleep):
        if type(end) is not int or end <= self.lookback_hours * 3600:
            raise ValueError("window must start after the Unix epoch")
        if not user_agents:
            raise ValueError("expected at least one user agent")
        self.completed.clear()
        start = end - self.lookback_hours * 3600
        attempts, windows, candidates = [], [], {}
        for mid in self.mids:
            hits, window = self._sample(directory, mid, start, end, transport, user_agents, sleep, attempts)
            windows.append(window)
            for aid, origins in hits.items():
                for origin in origins:
                    origin.update(start=start, end=end, baseline=window["baseline"])
                candidates.setdefault(aid, []).extend(origins)
        return candidates, attempts, windows
