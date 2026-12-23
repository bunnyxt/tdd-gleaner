"""Offline generation of uploader schedules and filtering of uploader plans."""

import csv
from collections import defaultdict
from pathlib import Path

from .templates.listings import parse_mid


EXCLUSIONS = "excluded_mids.txt"
# Interval -> (lookback hours, number of files)
LAYOUT = {"1h": (24, 1), "1d": (48, 1), "7d": (336, 4), "30d": (1488, 32)}


def excluded_mids(folder: Path) -> set[str]:
    path = folder / EXCLUSIONS
    if path.is_symlink() or not path.is_file():
        raise ValueError(f"expected a regular {EXCLUSIONS} file")
    result = set()
    for number, value in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
        try:
            mid = parse_mid(value)
        except ValueError:
            raise ValueError(f"{EXCLUSIONS}:{number}: expected a valid MID") from None
        if mid != value:
            raise ValueError(f"{EXCLUSIONS}:{number}: use canonical MID {mid}")
        if mid in result:
            raise ValueError(f"{EXCLUSIONS}:{number}: duplicate MID {mid}")
        result.add(mid)
    return result


def _mid(row):
    if None in row or None in row.values() or row.get("template", "recent-uploader") != "recent-uploader":
        raise ValueError("expected an uploader CSV row")
    name = row.get("instance_id", "")
    mid = parse_mid(row.get("mid", name.removeprefix("recent-uploader_")))
    if "instance_id" in row and name != f"recent-uploader_{mid}":
        raise ValueError("expected an uploader instance ID matching its MID")
    return mid


def _write_instances(folder, groups):
    folder.mkdir()
    for (interval, suffix), mids in sorted(groups.items()):
        hours, _ = LAYOUT[interval]
        lines = ["template: recent-uploader", "enabled: true", "schedule:",
                 f"  interval: {interval}", "params:", "  mids:"]
        lines.extend(f'    - "{mid}"' for mid in sorted(mids, key=int))
        lines.extend([f"  lookback_hours: {hours}", "  pages: 4"])
        path = folder / f"recent-uploader_{interval}{suffix}.yaml"
        path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def generate(source: Path, output: Path, registry: Path, *, build: bool) -> dict:
    """Use one exclusion set across tiers. Plans can have multiple windows per MID."""
    excluded = excluded_mids(registry)
    seen, groups = set(), defaultdict(list)
    kept, skipped = [], []
    with source.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.DictReader(stream, strict=True)
        fields = reader.fieldnames or []
        if len(fields) != len(set(fields)) or not {"mid", "instance_id"}.intersection(fields):
            raise ValueError("expected unique CSV columns including mid or instance_id")
        for row in reader:
            mid = _mid(row)
            if build:
                if mid in seen:
                    raise ValueError(f"duplicate uploader MID {mid}")
                seen.add(mid)
                if row.get("interval") not in LAYOUT:
                    raise ValueError(f"expected interval in {', '.join(LAYOUT)}")
            if mid in excluded:
                skipped.append(row)
                continue
            kept.append(row)
            if build:
                interval = row["interval"]
                _, count = LAYOUT[interval]
                suffix = f"-{int(mid) % count + 1:02d}" if count > 1 else ""
                groups[interval, suffix].append(mid)

    if build and not kept:
        raise ValueError("empty uploader registry after filtering")
    output.mkdir()
    for filename, rows in (("effective.csv", kept), ("excluded.csv", skipped)):
        with (output / filename).open("x", encoding="utf-8", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=fields)
            writer.writeheader()
            writer.writerows(rows)
    if build:
        _write_instances(output / "instances", groups)
    return {"kept": len(kept), "excluded": len(skipped)}
