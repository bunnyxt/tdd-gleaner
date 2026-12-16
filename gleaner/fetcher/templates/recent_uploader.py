"""Sample recent uploads for every configured author on each invocation."""

import sqlite3

from .listings import can_continue_backfill, parse_mid


class RecentUploader:
    default_timeout_seconds = 540

    def __init__(self, params):
        allowed = {"mids", "lookback_hours", "pages"}
        if not isinstance(params, dict) or params.keys() - allowed:
            raise ValueError("unexpected recent-uploader parameters")
        mids = params.get("mids")
        if not isinstance(mids, list) or not mids:
            raise ValueError("mids must be a nonempty list")
        self.mids = [parse_mid(mid) for mid in mids]
        if len(set(self.mids)) != len(self.mids):
            raise ValueError("duplicate mid")
        self.lookback_hours = params.get("lookback_hours", 24)
        self.pages = params.get("pages", 4)
        if type(self.lookback_hours) is not int or self.lookback_hours < 1:
            raise ValueError("lookback_hours must be a positive integer")
        if type(self.pages) is not int or self.pages < 1:
            raise ValueError("pages must be a positive integer")

    @staticmethod
    def create_tables(db):
        # The canonical MID is the identity within this template, independent
        # of which runner currently owns the schedule.
        db.execute("""CREATE TABLE IF NOT EXISTS uploader_exports (
            mid TEXT NOT NULL,
            aid TEXT NOT NULL,
            run_id TEXT NOT NULL,
            PRIMARY KEY (mid, aid)
        )""")

    def initialize(self, db: sqlite3.Connection):
        self.create_tables(db)

    def select_new(self, db: sqlite3.Connection, candidates: dict) -> dict:
        new = {}
        for aid, origins in candidates.items():
            unseen = [origin for origin in origins if db.execute(
                "SELECT 1 FROM uploader_exports WHERE mid=? AND aid=?", (origin["mid"], aid)
            ).fetchone() is None]
            if unseen:
                new[aid] = unseen
        return new

    def on_exported(self, db: sqlite3.Connection, run_id: str, new: dict):
        db.executemany(
            "INSERT INTO uploader_exports VALUES (?, ?, ?) ON CONFLICT(mid, aid) DO NOTHING",
            ((origin["mid"], aid, run_id) for aid, origins in new.items() for origin in origins),
        )

    def _sample(self, mid, start, end, pages, hours):
        hits = {}
        first = len(pages.attempts)
        status = "partial"
        window_error = None
        pagination = None
        ordered = True
        oldest = None
        gap = None
        empty_pages = 0
        for page in range(1, self.pages + 1):
            done = pages.fetch({"mid": mid}, page, start, end, hours, hits)
            record = pages.attempts[-1]
            if "total" in record:
                current = (record["size"], record["total"])
                if pagination is None:
                    pagination = current
                elif pagination != current:
                    reason = "pagination_changed"
                    window_error = "uploader pagination changed"
                    gap = 1
                    break
            if record["errors"]:
                gap = gap or page
                reason = "invalid_page" if "total" in record else "request_error"
                if hours is None and can_continue_backfill(record):
                    continue
                if page == 1 and not hits:
                    status = "failed"
                break
            cutoff = False
            if record["received"]:
                # Check ordering across empty pages too. One older row on a
                # sparse page could be pinned, so require another older row.
                ordered = ordered and record["descending"] and (oldest is None or record["newest"] <= oldest)
                oldest = record["oldest"]
                cutoff = (ordered and gap is None and oldest < start
                          and (not record.get("short_page") or record["before_start"] >= 2))
            else:
                empty_pages += 1
            if done or cutoff:
                reason = "last_page" if done else "cutoff"
                if gap is None:
                    status = "complete"
                break
        else:
            reason = "page_limit"
            window_error = "uploader page limit reached"

        sent = [attempt for attempt in pages.attempts[first:] if attempt["sent"]]
        window = dict(mid=mid, start=start, end=end, lookback_hours=hours,
                      status=status, pages=len({a["page"] for a in sent}),
                      attempts=len(sent), empty_pages=empty_pages, stop_reason=reason,
                      unique_count=len(hits) if status != "failed" else None)
        if status != "complete":
            # This is a diagnostic, not a stable cursor. Keep the boundary
            # second in the gap because multiple posts can share a timestamp.
            upper = end
            if gap is None and ordered and oldest is not None and oldest >= start:
                upper = min(end, oldest + 1)
            window.update(next_page=gap or page + 1, uncovered=dict(start=start, end=upper))
        if window_error:
            window["error"] = window_error
        return hits, window

    def fetch(self, end: int, pages, *, start=None, interval_seconds=None):
        """Overlap two planned intervals, preserving any longer configured lookback."""
        hours = None
        if start is None:
            seconds = self.lookback_hours * 3600
            if interval_seconds is not None:
                if type(interval_seconds) is not int or interval_seconds < 1:
                    raise ValueError("interval_seconds must be a positive integer")
                seconds = max(seconds, 2 * interval_seconds)
            start = end - seconds
            hours = seconds // 3600 if seconds % 3600 == 0 else seconds / 3600
        if not 0 < start < end:
            raise ValueError("expected a positive publication window")
        windows, candidates = [], {}
        for mid in self.mids:
            hits, window = self._sample(mid, start, end, pages, hours)
            windows.append(window)
            for aid, origins in hits.items():
                for origin in origins:
                    origin.update(start=start, end=end)
                candidates.setdefault(aid, []).extend(origins)
        return candidates, windows
