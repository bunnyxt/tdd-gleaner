"""Publish committed batches, including batches from retired groups."""

import json
import logging
import sqlite3
from contextlib import closing, contextmanager

from ...util import parse_aid
from ..templates.recent_uploader import RecentUploader


def _publish(db, base, history, relative):
    # Different uploader instances may recover the same pending directory.
    # Serialize publication, but never hold a write transaction during HTTP.
    with db:
        db.execute("BEGIN IMMEDIATE")
        if not db.execute("SELECT 1 FROM pending_exports WHERE directory=?", (relative,)).fetchone():
            return  # Already recovered by another instance.
        directory = base / relative
        if not directory.exists():
            directory.with_name("." + directory.name).rename(directory)
        manifest = json.loads((directory / "manifest.json").read_text(encoding="utf-8"))
        history.finish(manifest, directory)
        db.execute("DELETE FROM pending_exports WHERE directory=?", (relative,))


def _recover(db, base, history, *, continue_on_error=False):
    for (relative,) in db.execute("SELECT directory FROM pending_exports").fetchall():
        try:
            _publish(db, base, history, relative)
        except (OSError, ValueError, TypeError, KeyError, AttributeError, sqlite3.Error) as exc:
            if not continue_on_error:
                raise
            logging.getLogger(__name__).warning("Retaining unpublished batch %s: %s", relative, exc)


def recover_publications(history):
    """Recover committed exports before waiting for another (possibly retired) slot."""
    paths = [(history.root / "uploader-state.sqlite", history.root)]
    for name in history.unpublished_instances():
        home = history.root / "data" / name
        paths.append((home / "state.sqlite", home))
    for path, base in paths:
        if path.is_file():
            with closing(sqlite3.connect(path, timeout=15)) as db:
                if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='pending_exports'").fetchone():
                    _recover(db, base, history, continue_on_error=True)


def _import_group(db, home, history):
    """Old export keys contain no author. Recover owners from sealed rows."""
    with closing(sqlite3.connect(home / "state.sqlite")) as legacy:
        _recover(legacy, home, history)
        tables = {r[0] for r in legacy.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if "recent_exports" not in tables:
            return
        exports = dict(legacy.execute("SELECT aid, run_id FROM recent_exports"))
    needed_runs = set(exports.values())
    for path in (home / "runs").glob("*/*/outbox.jsonl"):
        run_id = path.parent.name
        if not exports:
            break
        if run_id not in needed_runs:
            continue
        with path.open(encoding="utf-8") as rows:
            for line in rows:
                row = json.loads(line)
                aid = str(parse_aid(row["aid"]))
                if exports.get(aid) != run_id:
                    continue
                mids = {str(parse_aid(origin["mid"])) for origin in row["metadata"]["origins"]}
                if mids:
                    db.executemany("INSERT OR IGNORE INTO uploader_exports VALUES (?, ?, ?)",
                                   ((mid, aid, run_id) for mid in mids))
                    del exports[aid]
    if exports:
        raise ValueError(f"missing legacy uploader outbox data for {home.name}")


def _upgrade_uploaders(db, history):
    # Import all groups once, even if the first run uses a new roster.
    with db:
        db.execute("BEGIN IMMEDIATE")
        if db.execute("PRAGMA user_version").fetchone()[0]:
            return
        RecentUploader.create_tables(db)
        for path in (history.root / "data").glob("*/state.sqlite"):
            binding = path.parent / "identity.json"
            if not binding.exists():
                with closing(sqlite3.connect(path)) as legacy:
                    # Only the legacy uploader used this table. Leave its contents untouched.
                    if legacy.execute("SELECT 1 FROM sqlite_master WHERE name='uploader_baselines'").fetchone():
                        raise ValueError(f"missing legacy uploader identity for {path.parent.name}")
            elif json.loads(binding.read_text(encoding="utf-8"))["template"] == "recent-uploader":
                _import_group(db, path.parent, history)
        db.execute("PRAGMA user_version=1")


@contextmanager
def state(history, home, template, directory):
    shared = template == "recent-uploader"
    base = history.root if shared else home
    path = base / ("uploader-state.sqlite" if shared else "state.sqlite")
    with closing(sqlite3.connect(path, timeout=15)) as db:
        db.execute("CREATE TABLE IF NOT EXISTS pending_exports (directory TEXT PRIMARY KEY)")
        if shared and not db.execute("PRAGMA user_version").fetchone()[0]:
            try:
                _upgrade_uploaders(db, history)
            except (KeyError, TypeError, AttributeError) as exc:
                raise ValueError(f"invalid legacy uploader data: {exc}") from exc
        _recover(db, base, history, continue_on_error=shared)
        relative = str(directory.relative_to(base))
        yield db, relative
        _publish(db, base, history, relative)
