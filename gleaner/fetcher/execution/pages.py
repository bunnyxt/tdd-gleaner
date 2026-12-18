"""Attach one instance's window and provenance to each service attempt."""

import logging
import time

from ...service import ApiError, BilibiliService
from ...service.base import send
from ..templates.listings import listing


class WindowExpired(Exception):
    pass


class Pages:
    def __init__(self, directory, config, *, client_type=BilibiliService,
                 transport=None, sleep=time.sleep, deadline=None):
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

        create = client_type if isinstance(config, dict) else client_type.from_file
        self.client = create(config, on_attempt=self._record, transport=fetch, sleep=pause)

    def _record(self, record, body):
        record.update(self.context, sent=True, discovered_at=record["finished_at"], filtered=0, errors=[])
        self.attempts.append(record)
        if body is not None:
            raw = f"raw/{len(self.attempts)}.bin"
            try:
                (self.directory / "raw").mkdir(mode=0o700, parents=True, exist_ok=True)
                (self.directory / raw).write_bytes(body)
                record["raw"] = raw
            except OSError:
                logging.getLogger(__name__).warning("Cannot record response for call %s", record["call_id"])
        if record["outcome"] != "ok":
            reason = {"http_error": f"http_{record['http_status']}", "api_error": f"api_{record['api_code']}"}
            record["errors"].append(reason.get(record["outcome"], record["outcome"]))

    def _request(self, method, *args):
        try:
            return method(*args)
        except ApiError:
            return None  # The callback already recorded every failed send.
        except WindowExpired:
            self.attempts.append(dict(self.context, sent=False, outcome="deadline", errors=["deadline"]))
            return None

    def fetch_issue(self, issue):
        self.context = {"target": {"issue": issue}}
        return self._request(self.client.get_rank, issue)

    def fetch(self, target, page, start, end, lookback_hours, hits):
        self.context = dict(target=target, page=page, start=start, end=end, lookback_hours=lookback_hours)
        if "mid" in target:
            data = self._request(self.client.uploader_archives, target["mid"], page)
        else:
            data = self._request(self.client.search_video, target["keyword"], start, end, page)
        if data is None:
            return False
        record = self.attempts[-1]
        rows, done = listing(data, target, page, start, end, record, rolling=lookback_hours is not None)
        for aid, origin in rows:
            origin.update(request=len(self.attempts), discovered_at=record["discovered_at"])
            hits.setdefault(aid, []).append(origin)
        return done
