"""Normalize video listing rows and audit publication-window coverage."""

from ...util import parse_aid


def parse_mid(value):
    if type(value) is not int and not (isinstance(value, str) and value.isascii() and value.isdecimal()):
        raise ValueError("expected a positive integer or decimal string for each mid")
    return str(parse_aid(value))


def _archive_publisher(item):
    """The publisher can differ from the queried MID on a shared upload."""
    owner = item.get("owner")
    owner_mid = owner.get("mid") if isinstance(owner, dict) else None
    identifiers = (item.get("upMid"), item.get("mid"), owner_mid)
    publishers = {parse_mid(value) for value in identifiers if value is not None}
    if len(publishers) > 1:
        raise ValueError("conflicting publisher IDs")
    return next(iter(publishers), None)


def listing(data, target, page, start, end, record):
    """Check the source's own pagination before advancing a publication window."""
    search = "keyword" in target
    if search:
        size, total = data["pagesize"], data["numResults"]
        items = data.get("result", [] if total == 0 else None)
    else:
        meta = data["page"]
        size, total = meta["size"], meta["total"]
        items = data["archives"]
    record.update(total=total, size=size, received=len(items))
    errors = record["errors"]
    offset = (page - 1) * size
    expected = min(size, max(0, total - offset))
    if not search and len(items) < expected:
        # Archive pagination counts positions. Even an entire page can be hidden.
        record["short_page"] = True
    elif len(items) != expected or (page > 1 and not items):
        errors.append("inconsistent page length")
    rows, dates = [], []
    for pos, item in enumerate(items, 1):
        try:
            aid = str(parse_aid(item["aid"]))
            published = item["pubdate"]
            if type(published) is not int or published <= 0:
                raise ValueError
            if search and item.get("type", "video") != "video":
                raise ValueError
        except (TypeError, KeyError, ValueError):
            errors.append(f"invalid item at {pos}")
            continue
        if search:
            publisher = item.get("upMid") or item.get("mid")
        else:
            try:
                publisher = _archive_publisher(item)
            except ValueError:
                errors.append(f"invalid publisher at {pos}")
                continue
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
    if len(dates) < len(items):
        record["invalid_rows"] = len(items) - len(dates)
    if dates:
        record.update(oldest=min(dates), newest=max(dates),
                      descending=all(a >= b for a, b in zip(dates, dates[1:])))
    done = offset + size >= total
    if search:
        record["more_pages"] = not done
        if done and total == 1000:
            errors.append("possible search cap; split window")
        count = data.get("numPages")
        # Empty searches can report either zero pages or one empty page.
        expected_pages = (total + size - 1) // size
        if count is not None and count != expected_pages and not (total == 0 and count == 1):
            if not done and page >= count:
                # No next page is available despite the reported total.
                errors.append("truncated search")
                done = True
            else:
                errors.append("inconsistent search page count")
    return rows, done


def can_continue_backfill(record):
    """Row errors leave the window incomplete, but pagination may still be valid."""
    return (record.get("invalid_rows", 0) > 0
            and len(record["errors"]) == record["invalid_rows"]
            and record["page"] * record["size"] < record["total"])
