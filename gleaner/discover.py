"""Run one discovery fetcher for a publication window or an incremental update."""

import argparse
import csv
import json
import time
import uuid
from datetime import datetime
from http.client import HTTPException
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener
from zoneinfo import ZoneInfo

from .bilibili import rate_limit_reason
from .discovery_runtime import identity, request_slot, runtime
from .discovery_sources import address, listing, number, ranking
from .discovery_worker import DiscoveryWorker, WorkerError
from .util import canonical_json, parse_aid, sha256_bytes, sha256_file, utc_now

LIMIT = 4 * 1024 * 1024


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


def get(url, headers):
    opener = build_opener(ProxyHandler({}), NoRedirect())
    try:
        response = opener.open(Request(url, headers=headers), timeout=20)
    except HTTPError as error:
        response = error
    with response:
        return response.code, response.read(LIMIT + 1)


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
        jobs.append(({"keyword": config["keyword"]}, 0))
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


def export(directory, manifest, candidates):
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
            print(canonical_json(dict(aid=int(aid), metadata=metadata)), file=forced if force else normal)
            writer.writerow([aid])
    manifest.update(candidates=len(candidates), occurrences=sum(map(len, candidates.values())),
                    requests=len(manifest["attempts"]), finished_at=utc_now())
    (directory / "manifest.json").write_text(json.dumps(manifest, indent=2, ensure_ascii=False) + "\n", encoding="utf8")
    (directory / "README.md").write_text(
        "# Private discovery run\n\nSee manifest.json for attempts, windows and gaps. "
        "Request numbers are one-based. Raw files contain bounded response bodies. "
        "Candidates retain all origins. The normal and force_include files partition them. "
        "Nothing has been submitted. Verify here with shasum -a 256 -c CHECKSUMS.sha256.\n")
    paths = sorted(p for p in directory.rglob("*") if p.is_file())
    with (directory / "CHECKSUMS.sha256").open("w") as checks:
        for path in paths:
            print(sha256_file(path), path.relative_to(directory), sep="  ", file=checks)


def fetch_page(directory, attempts, target, page, lower, end, agent, transport, candidates):
    url, referer = address(target, page, lower, end)
    headers = {"User-Agent": agent, "Referer": referer,
               "Accept": "application/json, text/plain, */*",
               "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8"}
    record = dict(target=target, page=page, start=lower, end=end, url=url,
                  headers=headers, via=transport.id if isinstance(transport, DiscoveryWorker) else "direct",
                  started_at=utc_now(), filtered=0, errors=[])
    attempts.append(record)
    try:
        status, body = transport(url, headers)
    except (OSError, HTTPException) as exc:
        record["errors"].append(str(exc) if isinstance(exc, WorkerError) else type(exc).__name__)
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


def _run(config, owner, home, start, end, *, incremental=False, budget=10,
         pages=10, delay=3, ua_index=0, transport=None, sleep=time.sleep):
    number(start, 1)
    number(end, start + 1)
    number(budget, 1)
    number(pages, 1)
    number(delay, 2)
    agents = config.get("user_agents", ["Gleaner/0.1"])
    if not isinstance(agents, list) or not agents or not all(
            isinstance(a, str) and a.strip() and len(a) <= 512
            and a.isascii() and a.isprintable() for a in agents):
        raise ValueError("invalid user_agents")
    gate = home.parent / (".evocalrank" if owner["source"] == "evocalrank" else ".bilibili")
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
    request = transport or get
    if transport is None and jobs and owner["source"] != "evocalrank":
        if not config.get("worker"):
            raise ValueError("a private discovery worker configuration is required")
        request = DiscoveryWorker(config["worker"])
    run_id = uuid.uuid4().hex
    stamp = datetime.now(ZoneInfo("America/Los_Angeles")).date()
    directory = home / f"{stamp}-{run_id}"
    directory.mkdir(mode=0o700, parents=True)
    (directory / "raw").mkdir()
    attempts, candidates = [], {}
    manifest = dict(owner, version=2, run_id=run_id, started_at=utc_now(), start=start, end=end,
                    mode="incremental" if state_path else "window", budget=budget, pages=pages,
                    delay=delay, config_sha256=sha256_bytes(canonical_json(config).encode()),
                    due=len(jobs), completed=0, failures=0, submitted=0, attempts=attempts,
                    stop="interrupted")
    try:
        for _, target, lower in jobs:
            key = canonical_json(target)
            for page in range(1, pages + 1):
                if len(attempts) >= budget:
                    manifest["stop"] = "request_budget"
                    break
                with request_slot(gate, directory, delay, sleep) as pause:
                    if pause is None:
                        manifest["stop"] = "upstream_paused"
                        break
                    agent = agents[(ua_index + len(attempts)) % len(agents)]
                    state.setdefault(key, {})["attempt"] = end
                    done = fetch_page(directory, attempts, target, page, lower, end,
                                      agent, request, candidates)
                    record = attempts[-1]
                    if record.get("rate_limited") or record.get("verification_required"):
                        manifest.update(stop="rate_limit", failures=1)
                        break
                    pause.unlink()
                if record["errors"]:
                    manifest.update(stop="source_error", failures=1)
                    break
                if done:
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
        export(directory, manifest, candidates)
    # Only archived packages advance discovery. Delivery is tracked separately.
    if state_path:
        temp = state_path.with_name(state_path.name + "." + run_id)
        saved = dict(identity=owner, start=start, targets=state)
        if manifest["failures"]:
            saved["halt"] = directory.name
        temp.write_text(canonical_json(saved), encoding="utf8")
        temp.replace(state_path)
    return directory, manifest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("config", type=Path)
    parser.add_argument("root", type=Path)
    parser.add_argument("--start", type=int, required=True)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--end", type=int)
    mode.add_argument("--incremental", action="store_true")
    parser.add_argument("--budget", type=int, default=10)
    parser.add_argument("--pages", type=int, default=10)
    parser.add_argument("--delay", type=int, default=3)
    parser.add_argument("--ua-index", type=int, default=0)
    args = parser.parse_args()
    for path in (args.root, args.config):
        if any((p / ".git").exists() for p in (path.resolve(), *path.resolve().parents)):
            parser.error("use private configuration and output paths outside Git")
    directory, result = run(json.loads(args.config.read_text(encoding="utf8")), args.root,
                            args.start, int(time.time()) if args.incremental else args.end,
                            incremental=args.incremental, budget=args.budget, pages=args.pages,
                            delay=args.delay, ua_index=args.ua_index)
    print(directory)
    print(canonical_json({k: v for k, v in result.items() if k != "attempts"}))
    return 0 if result["stop"] == "complete" else 1


if __name__ == "__main__":
    raise SystemExit(main())
