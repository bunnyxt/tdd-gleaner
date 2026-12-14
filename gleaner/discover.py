"""Run one discovery fetcher for a publication window or an incremental update."""

import argparse
import csv
import json
import time
import uuid
from datetime import datetime
from http.client import HTTPException
from pathlib import Path
from zoneinfo import ZoneInfo

from .bilibili import rate_limit_reason
from .discovery_runtime import identity, runtime
from .discovery_sources import address, listing, number, ranking
from .discovery_worker import LIMIT, WorkerError, discovery_transport, transport_label
from .util import canonical_json, parse_aid, sha256_bytes, sha256_file, utc_now


def decode(status, body, record):
    if status != 200:
        record["rate_limited"] = bool(rate_limit_reason(status, None))
        raise ValueError(f"http_{status}")
    if len(body) > LIMIT:
        raise ValueError("response too large")
    data = json.loads(body)
    if not isinstance(data, dict):
        raise ValueError("expected object")
    payload = data.get("data")
    if data.get("v_voucher") or isinstance(payload, dict) and payload.get("v_voucher"):
        record["verification_required"] = True
        raise ValueError("verification required")
    code = data.get("code")
    record["code"] = code
    if code is not None and (type(code) is not int or code != 0):
        record["rate_limited"] = bool(rate_limit_reason(status, code)) or code in (-429, 412, 429)
        raise ValueError(f"api_{code}")
    if "issue" in record["target"]:
        return ranking(data, record["target"]["issue"], record)
    if code != 0 or not isinstance(payload, dict):
        raise ValueError("missing listing")
    return listing(payload, record["target"], record["page"],
                   record["start"], record["end"], record)


def plan(config, state, start, end):
    jobs = []
    tiers = config.get("interval_days", [1, 7, 30])
    if len(tiers) != 3 or sorted(tiers) != tiers:
        raise ValueError("expected three ordered intervals")
    for days in tiers:
        number(days, 1)
    for issue in config.get("issues", []):
        jobs.append(({"issue": number(issue, 1)}, None))
    if "keyword" in config:
        search = {"keyword": config["keyword"]}
        if config.get("search_api") == "wbi":
            search["search_api"] = "wbi"
        jobs.append((search, 0))
    for seed in config.get("uploaders", []):
        count = number(seed["recent_count"])
        days = tiers[0 if count >= 4 else 1 if count else 2]
        jobs.append(({"mid": str(parse_aid(seed["mid"]))}, days * 86400))
    if not jobs or len({canonical_json(t) for t, _ in jobs}) != len(jobs):
        raise ValueError("empty or duplicate targets")
    due = []
    overlap = number(config.get("overlap_seconds", 86400))
    for target, interval in jobs:
        last = state.get(canonical_json(target), {})
        watermark = number(last.get("through", 0))
        if watermark and (interval is None or end <= watermark or end < watermark + interval):
            continue
        lower = max(start, watermark - overlap) if watermark else start
        due.append((last.get("attempt", 0), target, lower))
    return sorted(due, key=lambda job: job[0])


def previously_queued(home):
    """The sealed outboxes are the queue and its deduplication history."""
    seen = set()
    for checks in home.glob("*/CHECKSUMS.sha256"):
        outbox = checks.parent / "outbox.jsonl"
        digests = [line.split("  ")[0] for line in checks.read_text().splitlines()
                   if line.endswith("  outbox.jsonl")]
        if not digests and not outbox.exists():
            continue  # Other run modes have no outbox.
        if not outbox.is_file() or digests != [sha256_file(outbox)]:
            raise ValueError(f"invalid outbox in {checks.parent.name}")
        with outbox.open(encoding="utf8") as rows:
            seen.update(str(parse_aid(json.loads(line)["aid"])) for line in rows)
    return seen


def export(directory, manifest, candidates, seen=None):
    queued = []
    with (directory / "candidates.jsonl").open("w", encoding="utf8") as all_rows, \
            (directory / "normal.jsonl").open("w", encoding="utf8") as normal, \
            (directory / "force_include.jsonl").open("w", encoding="utf8") as forced, \
            (directory / "aids.csv").open("w", newline="") as aids:
        writer = csv.writer(aids)
        writer.writerow(["aid"])
        for aid, origins in candidates.items():
            force = any(o["source"] == "evocalrank" for o in origins)
            metadata = dict(fetcher_id=manifest["fetcher_id"], run_id=manifest["run_id"], origins=origins)
            print(canonical_json(dict(metadata, aid=aid, force_include=force)), file=all_rows)
            item = canonical_json(dict(aid=int(aid), metadata=metadata))
            print(item, file=forced if force else normal)
            if seen is not None and aid not in seen:
                queued.append(item)
            writer.writerow([aid])
    manifest.update(candidates=len(candidates), occurrences=sum(map(len, candidates.values())),
                    requests=len(manifest["attempts"]),
                    failed_attempts=sum(bool(a["errors"]) for a in manifest["attempts"]),
                    finished_at=utc_now())
    if seen is not None:
        # Publish valid observations even from a partial crawl. Never mark as delivered.
        with (directory / "outbox.jsonl").open("w", encoding="utf8") as queue:
            for item in queued:
                print(item, file=queue)
        attempts = manifest["attempts"]
        manifest.update(locally_queued=len(queued), previously_queued=len(candidates) - len(queued),
                        duplicate_rows=manifest["occurrences"] - len(candidates),
                        received=sum(r.get("received", 0) for r in attempts),
                        before_start=sum(r.get("before_start", 0) for r in attempts),
                        at_or_after_end=sum(r.get("at_or_after_end", 0) for r in attempts))
    (directory / "manifest.json").write_text(json.dumps(manifest, indent=2, ensure_ascii=False) + "\n", encoding="utf8")
    (directory / "README.md").write_text(
        "# Private discovery run\n\nSee manifest.json for attempts, windows and gaps. "
        "Request numbers are one-based. Raw files contain bounded response bodies. "
        "Candidates retain all origins. The normal and force_include files partition them. "
        "If present, outbox.jsonl contains only new local queue items. "
        "Nothing has been submitted. Verify here with shasum -a 256 -c CHECKSUMS.sha256.\n")
    paths = sorted(p for p in directory.rglob("*") if p.is_file())
    temp = directory / "checks.tmp"
    with temp.open("w") as checks:
        for path in paths:
            print(sha256_file(path), path.relative_to(directory), sep="  ", file=checks)
    temp.replace(directory / "CHECKSUMS.sha256")


def fetch_page(directory, attempts, target, page, lower, end, agent, transport, candidates):
    url, referer = address(target, page, lower, end)
    headers = {"User-Agent": agent, "Referer": referer,
               "Accept": "application/json, text/plain, */*",
               "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8"}
    record = dict(target=target, page=page, start=lower, end=end, url=url,
                  headers=headers, via=transport_label(transport),
                  started_at=utc_now(), filtered=0, errors=[])
    attempts.append(record)
    try:
        status, body = transport(url, headers)
    except (OSError, HTTPException) as exc:
        record["errors"].append(str(exc) if isinstance(exc, WorkerError) else type(exc).__name__)
        record["timed_out"] = isinstance(exc, TimeoutError)
        record["finished_at"] = utc_now()
        return False
    raw = f"raw/{len(attempts)}.bin"
    (directory / raw).write_bytes(body[:LIMIT])
    record.update(status=status, raw=raw, sha256=sha256_bytes(body[:LIMIT]),
                  truncated=len(body) > LIMIT, discovered_at=utc_now())
    try:
        rows, done = decode(status, body, record)
    except (ValueError, KeyError, TypeError, RecursionError) as exc:
        record["errors"].append(str(exc)[:160])
        return False
    for aid, origin in rows:
        origin.update(request=len(attempts), discovered_at=record["discovered_at"])
        candidates.setdefault(aid, []).append(origin)
    return done


def run(config, root, start, end, **options):
    owner = identity(config)
    with runtime(root, owner) as home:
        return _run(config, owner, home, start, end, **options)


def recent_day(config, root, end=None, retries=2, **options):
    """One keyword, rolling publication window, per-instance pending batches."""
    if "keyword" not in config:
        raise ValueError("recent-day mode requires one keyword")
    if end is None:
        end = int(time.time())
    return run(config, root, end - 86400, end, recent=True, retries=retries, **options)


def _run(config, owner, home, start, end, *, incremental=False, budget=10,
         pages=10, delay=3, ua_index=0, transport=None, sleep=time.sleep, recent=False,
         latest_page=False, retries=0):
    if recent and (incremental or owner["source"] != "keyword" or end - start != 86400):
        raise ValueError("invalid recent-day run")
    if latest_page and not recent:
        raise ValueError("latest-page sampling requires a recent-day run")
    number(start, 1)
    number(end, start + 1)
    number(budget, 1)
    number(pages, 1)
    number(delay, 2)
    number(retries)
    agents = config.get("user_agents", ["Gleaner/0.1"])
    if not isinstance(agents, list) or not agents or not all(
            isinstance(a, str) and a.strip() and len(a) <= 512
            and a.isascii() and a.isprintable() for a in agents):
        raise ValueError("invalid user_agents")
    state_path = home / "state.json" if incremental else None
    state = {}
    if state_path and state_path.exists():
        saved = json.loads(state_path.read_text(encoding="utf8"))
        if saved.get("identity") != owner:
            raise ValueError("state belongs to another fetcher")
        if saved.get("halt"):
            raise ValueError("source halted; review the recorded run before clearing halt")
        if saved["start"] != start:
            raise ValueError("keep the initial lower bound fixed for this state")
        state = saved["targets"]
    jobs = plan(config, state, start, end)
    seen = previously_queued(home) if recent else None
    request = transport
    if jobs and request is None:
        request = discovery_transport(config)
    run_id = uuid.uuid4().hex
    stamp = datetime.now(ZoneInfo("America/Los_Angeles")).date()
    directory = home / f"{stamp}-{run_id}"
    directory.mkdir(mode=0o700, parents=True)
    (directory / "raw").mkdir()
    attempts, candidates = [], {}
    manifest = dict(owner, version=2, run_id=run_id, started_at=utc_now(), start=start, end=end,
                    mode="incremental" if state_path else "window", budget=budget, pages=pages,
                    delay=delay, retries=retries, config_sha256=sha256_bytes(canonical_json(config).encode()),
                    due=len(jobs), completed=0, failures=0, submitted=0, attempts=attempts,
                    stop="interrupted")
    if recent:
        manifest["mode"] = "recent_day"
        manifest["search_scope"] = "latest_page" if latest_page else "bounded"
    try:
        for _, target, lower in jobs:
            if latest_page:
                target = dict(target, latest_page=True)
            key = canonical_json(target)
            for page in range(1, pages + 1):
                if len(attempts) >= budget:
                    manifest["stop"] = "request_budget"
                    break
                agent = agents[(ua_index + len(attempts)) % len(agents)]
                state.setdefault(key, {})["attempt"] = end
                for retry in range(min(retries + 1, budget - len(attempts))):
                    sleep(delay * (1 + retry))
                    done = fetch_page(directory, attempts, target, page, lower, end,
                                      agent, request, candidates)
                    record = attempts[-1]
                    record["retry"] = retry
                    if not record.get("timed_out") and record.get("status") not in (502, 504):
                        break
                if record["errors"]:
                    limited = record.get("rate_limited") or record.get("verification_required")
                    manifest.update(stop="rate_limit" if limited else "source_error", failures=1)
                    break
                if done:
                    if not recent and "keyword" in target and any(a["filtered"] for a in attempts):
                        # Do not certify a backfill or advance a checkpoint on ignored bounds.
                        manifest.update(stop="window_mismatch", failures=1)
                        break
                    state[key]["through"] = end
                    manifest["completed"] += 1
                    break
            else:
                manifest["stop"] = "page_budget"
            if manifest["stop"] != "interrupted":
                break
        else:
            manifest["stop"] = "complete"
    finally:
        manifest["pending"] = len(jobs) - manifest["completed"]
        export(directory, manifest, candidates, seen)
    # Only archived packages advance discovery. Delivery is tracked separately.
    if state_path:
        temp = state_path.with_name(state_path.name + "." + run_id)
        saved = dict(identity=owner, start=start, targets=state)
        if manifest["failures"] and manifest["stop"] != "rate_limit":
            saved["halt"] = directory.name
        temp.write_text(canonical_json(saved), encoding="utf8")
        temp.replace(state_path)
    return directory, manifest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("config", type=Path)
    parser.add_argument("root", type=Path)
    window = parser.add_mutually_exclusive_group(required=True)
    window.add_argument("--start", type=int)
    window.add_argument("--recent-day", action="store_true",
                        help="search the preceding 24 hours and locally queue new keyword hits")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--end", type=int)
    mode.add_argument("--incremental", action="store_true")
    parser.add_argument("--latest-page", action="store_true",
                        help="sample only the latest keyword page without server date bounds")
    parser.add_argument("--budget", type=int, default=10)
    parser.add_argument("--pages", type=int, default=10)
    parser.add_argument("--delay", type=int, default=3)
    parser.add_argument("--ua-index", type=int, default=0)
    parser.add_argument("--retries", type=int, help="extra attempts for a timeout or gateway error")
    args = parser.parse_args()
    if args.recent_day and args.incremental:
        parser.error("--recent-day cannot use incremental checkpoints")
    if args.latest_page and not args.recent_day:
        parser.error("--latest-page requires --recent-day")
    if args.start is not None and not args.incremental and args.end is None:
        parser.error("--start requires --end or --incremental")
    for path in (args.root, args.config):
        if any((p / ".git").exists() for p in (path.resolve(), *path.resolve().parents)):
            parser.error("use private configuration and output paths outside Git")
    config = json.loads(args.config.read_text(encoding="utf8"))
    options = dict(budget=args.budget, pages=args.pages, delay=args.delay, ua_index=args.ua_index)
    if args.retries is not None:
        options["retries"] = args.retries
    if args.recent_day:
        directory, result = recent_day(config, args.root, end=args.end,
                                       latest_page=args.latest_page, **options)
    else:
        directory, result = run(config, args.root, args.start,
                                int(time.time()) if args.incremental else args.end,
                                incremental=args.incremental, **options)
    print(directory)
    print(canonical_json({k: v for k, v in result.items() if k != "attempts"}))
    return 0 if result["stop"] == "complete" else 1


if __name__ == "__main__":
    raise SystemExit(main())
