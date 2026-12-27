"""Traverse each WBI publication window with one per-keyword export state."""

from .exports import ExportedAids
from .submission import with_origins


class RecentKeyword(ExportedAids):
    default_timeout_seconds = 240
    PAGE_LIMIT = 50

    def __init__(self, params):
        allowed = {"keyword", "lookback_hours"}
        if not isinstance(params, dict) or params.keys() - allowed:
            raise ValueError("unexpected recent-keyword parameters")
        self.keyword = params.get("keyword")
        if (not isinstance(self.keyword, str) or not self.keyword.strip()
                or self.keyword != self.keyword.strip() or self.keyword.strip("\ufeff") != self.keyword
                or "\x00" in self.keyword or len(self.keyword.encode("utf-16-le")) > 200):
            raise ValueError("expected one keyword of at most 100 UTF-16 units without null characters")
        hours = params.get("lookback_hours")
        if not isinstance(hours, list) or not hours or any(type(h) is not int or h <= 0 for h in hours):
            raise ValueError("lookback_hours must be a nonempty list of positive integers")
        self.lookback_hours = tuple(hours)

    def submission(self, run, candidates):
        return with_origins(run, candidates)

    def _window(self, start, end, pages, hours):
        target = {"keyword": self.keyword, "search_api": "wbi"}
        hits = {}
        first = len(pages.attempts)
        errors = []
        pagination = None
        oldest = None
        for page in range(1, self.PAGE_LIMIT + 1):
            # A narrower WBI query can return different results for the same dates.
            before = len(hits)
            done = pages.fetch(target, page, start, end, hours, hits)
            record = pages.attempts[-1]
            errors.extend(record["errors"])
            if "total" not in record:
                # The request failed or expired. There is no next page to trust.
                break

            # Audit gaps without discarding later pages or changing the query.
            current = record["size"], record["total"]
            if pagination is not None and current != pagination:
                errors.append("search pagination changed")
            pagination = current
            if record["filtered"]:
                errors.append("search window mismatch")
            valid = record["received"] - record["filtered"] - record.get("invalid_rows", 0)
            if len(hits) - before < valid:
                errors.append("duplicate search result")
            if "oldest" in record:
                if not record["descending"] or (oldest is not None and record["newest"] > oldest):
                    errors.append("search results out of order")
                oldest = record["oldest"]
            if done:
                break
        else:
            errors.append("search page limit reached")

        sent = [a for a in pages.attempts[first:] if a["sent"]]
        if pagination is None:
            status = "failed"
        else:
            status = "partial" if errors else "complete"
        window = dict(start=start, end=end, lookback_hours=hours, status=status,
                      unique_count=len(hits) if pagination is not None else None,
                      more_pages=record.get("more_pages"), pages=len({a["page"] for a in sent}),
                      attempts=len(sent))
        if errors:
            window["error"] = ", ".join(dict.fromkeys(errors))
        return hits, window

    def fetch(self, end: int, pages, *, start=None, interval_seconds=None):
        """Use identical pagination for scheduled lookbacks and manual windows."""
        bounds = [(start, None)] if start is not None else [
            (end - hours * 3600, hours) for hours in self.lookback_hours
        ]
        if any(not 0 < lower < end for lower, _ in bounds):
            raise ValueError("expected a positive publication window")
        windows, candidates = [], {}
        for lower, hours in bounds:
            hits, window = self._window(lower, end, pages, hours)
            windows.append(window)
            # An incomplete window makes the incremental contribution unknown.
            window["added_count"] = None
            if all(w["status"] == "complete" for w in windows):
                window["added_count"] = len(hits.keys() - candidates.keys())
            for aid, origins in hits.items():
                for origin in origins:
                    origin.update(lookback_hours=hours, start=lower, end=end)
                candidates.setdefault(aid, []).extend(origins)
        return candidates, windows
