"""Anonymous candidate sources. No video details, labels or tracking decisions."""

import re
from urllib.parse import urlencode

from .util import parse_aid

API = "https://api.bilibili.com/x/"
RANK = "https://www.evocalrank.com/"
SECTIONS = {
    "main_rank", "second_rank", "super_hit", "pick_up", "oth_pickup",
    "Vocaloid_pick_up", "history-1-year", "history-10-year", "ed", "op",
}


def address(target, page, start, end):
    if "issue" in target:
        return RANK + f"data/rank_data/{target['issue']}.json", RANK
    if "mid" in target:
        params = dict(mid=target["mid"], ps=30, pn=page, keywords="", orderby="senddate")
        return API + "series/recArchivesByKeywords?" + urlencode(params), "https://space.bilibili.com/"
    params = dict(search_type="video", keyword=target["keyword"], order="pubdate",
                  page=page, page_size=30)
    if not target.get("latest_page"):
        params.update(pubtime_begin_s=start, pubtime_end_s=end - 1)
    path = "web-interface/wbi/search/type" if target.get("search_api") == "wbi" else "web-interface/search/type"
    return API + path + "?" + urlencode(params), "https://search.bilibili.com/"


def number(value, minimum=0):
    if type(value) is not int or value < minimum:
        raise ValueError("invalid count or timestamp")
    return value


def ranking(data, issue, record):
    if number(data["ranknum"], 1) != issue:
        raise ValueError("issue mismatch")
    if str(data["version"]) not in ("1.0", "1.2"):
        raise ValueError("unknown version")
    date = data["pubdate"]
    if isinstance(date, list) and len(date) == 1:
        date = date[0]
    if not isinstance(date, str) or not date.strip():
        raise ValueError("invalid issue date")
    record["issue_metadata"] = {k: v for k, v in data.items()
                                if k in ("version", "pubdate", "generate_timestamp")
                                or k.startswith("collect_")}
    errors = record["errors"]
    unknown = [k for k, v in data.items() if isinstance(v, list)
               and k not in SECTIONS | {"thanks_list", "pubdate"}]
    if unknown:
        errors.append("unknown sections")
        record["unknown_sections"] = unknown
    rows = []
    required = {"main_rank", "second_rank", "pick_up", "ed", "op",
                "Vocaloid_pick_up" if str(data["version"]) == "1.0" else "oth_pickup"}
    for section in sorted((SECTIONS & data.keys()) | required):
        items = data.get(section)
        if not isinstance(items, list):
            errors.append("invalid section " + section)
            continue
        for pos, item in enumerate(items, 1):
            try:
                avid = item["avid"]
                if not re.fullmatch(r"av[0-9]+", avid, re.I):
                    raise ValueError
                aid = str(parse_aid(avid[2:]))
            except (TypeError, ValueError, KeyError):
                errors.append(f"invalid avid at {section}/{pos}")
                continue
            rows.append((aid, dict(source="evocalrank", issue=issue, section=section,
                                   position=pos, rank=item.get("rank"), avid=avid,
                                   pubdate_raw=item.get("pubdate"))))
    if not rows:
        errors.append("empty issue")
    return rows, True


def listing(data, target, page, start, end, record, *, first_page_only=False):
    """Check the source's own pagination before advancing a publication window."""
    search = "keyword" in target
    if search:
        current, size, total = data["page"], data["pagesize"], data["numResults"]
        items = data.get("result", [] if total == 0 else None)
    else:
        meta = data["page"]
        current, size, total = meta["num"], meta["size"], meta["total"]
        items = data["archives"]
    number(total)
    number(size, 1)
    if number(current, 1) != page or not isinstance(items, list):
        raise ValueError("unexpected page or items")
    record.update(total=total, size=size, received=len(items))
    errors = record["errors"]
    offset = (page - 1) * size
    expected = min(size, max(0, total - offset))
    if not search and 0 < len(items) < expected:
        # Archive responses can contain fewer entries than the reported size.
        # Never treat a sparse page as proof of exhaustion.
        record["short_page"] = True
    elif len(items) != expected or (page > 1 and not items):
        errors.append("inconsistent page length")
    rows, dates = [], []
    for pos, item in enumerate(items, 1):
        try:
            aid = str(parse_aid(item["aid"]))
            published = number(item["pubdate"], 1)
            if search and item.get("type", "video") != "video":
                raise ValueError
        except (TypeError, KeyError, ValueError):
            errors.append(f"invalid item at {pos}")
            continue
        publisher = item.get("upMid") or item.get("mid")
        if not search:
            owner = item.get("owner")
            owner_mid = owner.get("mid") if isinstance(owner, dict) else None
            identifiers = (item.get("upMid"), item.get("mid"), owner_mid)
            if any(value is not None and str(value) != str(target["mid"]) for value in identifiers):
                errors.append(f"unexpected publisher at {pos}")
                continue
            publisher = publisher or owner_mid
        dates.append(published)
        if start <= published < end:
            origin = dict(target, source="keyword" if search else "uploader",
                          page=page, position=pos, published_at=published)
            if publisher:
                origin["publisher_mid"] = str(publisher)
            rows.append((aid, origin))
        else:
            record["filtered"] += 1
            bucket = "before_start" if published < start else "at_or_after_end"
            record[bucket] = record.get(bucket, 0) + 1
    if dates:
        record.update(oldest=min(dates), newest=max(dates))
        if not search:
            record["descending"] = all(a >= b for a, b in zip(dates, dates[1:]))
    done = offset + size >= total
    if search and (first_page_only or target.get("latest_page")):
        record["more_pages"] = not done
        return rows, True  # A first-page sample never advances a checkpoint.
    if search:
        # Do not end traversal on an old or pinned result. Check every row.
        if done and total >= 1000:
            errors.append("possible search cap; split window")
        if not done and page >= number(data.get("numPages", 0)):
            errors.append("truncated search")
    elif record.get("short_page"):
        if done:
            errors.append("incomplete final archive page")
        done = False
    elif dates and record["descending"] and max(dates) < start:
        # Old pinned posts on a sparse or unordered page can precede new uploads.
        done = True
    return rows, done
