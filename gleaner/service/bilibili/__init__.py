"""Single-page Bilibili API calls that preserve the upstream data payload."""

import json
from importlib.resources import files

from ...util import MAX_AID, parse_aid
from ..base import BaseService, InvalidResponse


def _integer(value, minimum=1):
    return type(value) is int and minimum <= value <= MAX_AID


def _validate_listing(current, size, total, items, requested, *, sparse=False):
    if not _integer(current) or current != requested:
        raise InvalidResponse("page_mismatch")
    if not _integer(size) or not _integer(total, 0):
        raise InvalidResponse("invalid_pagination")
    if not isinstance(items, list) or (not sparse and not items and total > (current - 1) * size):
        raise InvalidResponse("invalid_listing")


class BilibiliService(BaseService):
    enveloped = True
    # -404 missing, 62002 hidden, 62012 visible only to its uploader.
    unavailable_codes = {"video_view": {-404, 62002, 62012}}
    paths = json.loads(
        files(__package__).joinpath("workers").joinpath("shared").joinpath("routes.json").read_text("utf-8")
    )

    def search_video(self, keyword, start, end, page=1):
        """Search one page ordered by publication date within [start, end)."""
        # JavaScript trim also treats a byte-order mark as whitespace.
        if (not isinstance(keyword, str) or not keyword or keyword.strip() != keyword
                or keyword.startswith("\ufeff") or keyword.endswith("\ufeff")
                or len(keyword.encode("utf-16-le")) > 200):
            raise ValueError("expected a nonempty keyword of at most 100 UTF-16 units")
        if not _integer(start) or not _integer(end) or start >= end:
            raise ValueError("expected a nonempty publication window in positive Unix seconds")
        if not _integer(page):
            raise ValueError("expected a positive page number")

        def validate(data):
            if not isinstance(data, dict):
                raise InvalidResponse("invalid_search")
            total = data.get("numResults")
            # The upstream may omit the result key for an empty search.
            items = data.get("result", [] if total == 0 else None)
            _validate_listing(data.get("page"), data.get("pagesize"), total, items, page)
            if "numPages" in data and not _integer(data["numPages"], 0):
                raise InvalidResponse("invalid_pagination")

        query = dict(search_type="video", keyword=keyword, order="pubdate", page=page,
                     page_size=30, pubtime_begin_s=start, pubtime_end_s=end - 1)
        return self._get("search_video", query, validate)

    def uploader_archives(self, mid, page=1):
        """Return one page of an uploader's posts in publication order."""
        if not _integer(page):
            raise ValueError("expected a positive page number")

        def validate(data):
            if not isinstance(data, dict) or not isinstance(data.get("page"), dict):
                raise InvalidResponse("invalid_archives")
            meta = data["page"]
            _validate_listing(meta.get("num"), meta.get("size"), meta.get("total"),
                              data.get("archives"), page, sparse=True)

        query = dict(mid=parse_aid(mid), ps=30, pn=page, keywords="", orderby="senddate")
        return self._get("uploader_archives", query, validate)

    def video_view(self, aid):
        """Return the matching video object, including any additional fields."""
        aid = parse_aid(aid)

        def validate(data):
            if not isinstance(data, dict) or not _integer(data.get("aid")) or data["aid"] != aid:
                raise InvalidResponse("aid_mismatch")

        return self._get("video_view", {"aid": aid}, validate)

    def video_tags(self, aid):
        """Return the original tag list, including a valid empty list."""
        def validate(data):
            if not isinstance(data, list):
                raise InvalidResponse("invalid_tags")

        return self._get("video_tags", {"aid": parse_aid(aid)}, validate)
