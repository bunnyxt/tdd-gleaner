"""Sample recent uploads for every configured author on each invocation."""

import sqlite3

from ...util import parse_aid
from .exports import ExportedAids
from .listings import can_continue_backfill


class RecentUploader(ExportedAids):
    default_timeout_seconds = 540

    def __init__(self, params):
        allowed = {"mids", "lookback_hours", "pages"}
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
        if type(self.lookback_hours) is not int or self.lookback_hours < 1:
            raise ValueError("lookback_hours must be a positive integer")
        if type(self.pages) is not int or self.pages < 1:
            raise ValueError("pages must be a positive integer")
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

    def _sample(self, mid, start, end, pages, hours):
        hits = {}
        first = len(pages.attempts)
        status = "partial"
        window_error = None
        sparse_tail = None
        incomplete = False
        for page in range(1, self.pages + 1):
            done = pages.fetch({"mid": mid}, page, start, end, hours, hits)
            record = pages.attempts[-1]
            if record["errors"]:
                if hours is None and can_continue_backfill(record):
                    incomplete = True
                    sparse_tail = None
                    continue
                if page == 1 and not hits:
                    status = "failed"
                break
            if record.get("short_page"):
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
                if not incomplete:
                    status = "complete"
                if hours is not None:
                    self.completed.add(mid)
                break
        else:
            window_error = "uploader page limit reached"

        baseline = mid not in self.known_mids if hours is not None else None
        if baseline and status != "complete":
            baseline = None  # Still waiting for the first complete observation.
        sent = [attempt for attempt in pages.attempts[first:] if attempt["sent"]]
        window = dict(mid=mid, start=start, end=end, lookback_hours=hours,
                      status=status, baseline=baseline, pages=len({a["page"] for a in sent}),
                      attempts=len(sent),
                      unique_count=len(hits) if status != "failed" else None)
        if window_error:
            window["error"] = window_error
        return hits, window

    def fetch(self, end: int, pages, *, start=None):
        hours = self.lookback_hours if start is None else None
        if start is None:
            start = end - self.lookback_hours * 3600
        if not 0 < start < end:
            raise ValueError("expected a positive publication window")
        self.completed.clear()
        windows, candidates = [], {}
        for mid in self.mids:
            hits, window = self._sample(mid, start, end, pages, hours)
            windows.append(window)
            for aid, origins in hits.items():
                for origin in origins:
                    origin.update(start=start, end=end, baseline=window["baseline"])
                candidates.setdefault(aid, []).extend(origins)
        return candidates, windows
