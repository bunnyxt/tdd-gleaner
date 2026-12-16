"""Attach one fetcher's window and provenance to each service attempt."""

import time

from ..discovery_sources import listing
from ..service import ApiError, BilibiliService
from ..service._http import send


class WindowExpired(Exception):
    pass


class Pages:
    def __init__(self, directory, config, *, transport=None, sleep=time.sleep, deadline=None):
        self.directory = directory
        self.attempts = []
        self.context = {}

        def remaining():
            return float("inf") if deadline is None else deadline - time.time()

        def pause(seconds):
            if remaining() <= seconds:
                raise WindowExpired
            sleep(seconds)

        def fetch(url, headers, timeout):
            budget = min(remaining(), timeout)
            if budget <= 0:
                raise WindowExpired
            return (transport or send)(url, headers, budget)

        create = BilibiliService if isinstance(config, dict) else BilibiliService.from_file
        self.client = create(config, on_attempt=self._record, transport=fetch, sleep=pause)

    def _record(self, record, body):
        record.update(self.context, sent=True, status=record["http_status"], code=record["api_code"],
                      via=record["worker_id"], discovered_at=record["finished_at"],
                      will_retry=record["retry"], retry=record["attempt"] - 1, filtered=0, errors=[])
        self.attempts.append(record)
        if body is not None:
            record["raw"] = f"raw/{len(self.attempts)}.bin"
            (self.directory / "raw").mkdir(mode=0o700, parents=True, exist_ok=True)
            (self.directory / record["raw"]).write_bytes(body)
        if record["outcome"] != "ok":
            reason = {"http_error": f"http_{record['status']}", "api_error": f"api_{record['code']}"}
            record["errors"].append(reason.get(record["outcome"], record["outcome"]))

    def fetch(self, target, page, start, end, lookback_hours, hits):
        self.context = dict(target=target, page=page, start=start, end=end, lookback_hours=lookback_hours)
        try:
            if "mid" in target:
                data = self.client.uploader_archives(target["mid"], page)
            else:
                data = self.client.search_video(target["keyword"], start, end, page)
        except ApiError:
            return False  # The callback already recorded every failed send.
        except WindowExpired:
            self.attempts.append(dict(self.context, sent=False, outcome="deadline", errors=["deadline"]))
            return False
        record = self.attempts[-1]
        rows, done = listing(data, target, page, start, end, record, first_page_only="keyword" in target)
        for aid, origin in rows:
            origin.update(request=len(self.attempts), discovered_at=record["discovered_at"])
            hits.setdefault(aid, []).append(origin)
        return done
