"""Local POSIX coordination for independently scheduled discovery processes."""

import fcntl
import json
import re
from contextlib import contextmanager

from .util import canonical_json

SOURCES = {"keyword": "keyword", "uploaders": "uploader", "issues": "evocalrank"}


def identity(config):
    name = config.get("fetcher_id")
    if not isinstance(name, str) or not re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,63}", name):
        raise ValueError("invalid fetcher_id")
    selected = config.keys() & SOURCES.keys()
    if len(selected) != 1:
        raise ValueError("configure exactly one of keyword, uploaders or issues")
    key = selected.pop()
    allowed = {key, "fetcher_id", "user_agents"}
    if key != "issues":
        allowed.update(("worker", "overlap_seconds"))
    if key == "uploaders":
        allowed.add("interval_days")
    if config.keys() - allowed:
        raise ValueError("unexpected fetcher configuration fields")
    result = dict(fetcher_id=name, source=SOURCES[key])
    if key == "keyword":
        word = config[key]
        if (not isinstance(word, str) or not word.strip() or word != word.strip()
                or len(word.encode("utf-16-le")) > 200):
            raise ValueError("expected a single nonempty keyword of at most 100 UTF-16 units")
        result["keyword"] = word
    elif not isinstance(config[key], list) or not config[key]:
        raise ValueError("expected a nonempty target list")
    return result


@contextmanager
def runtime(root, owner):
    home = root / owner["fetcher_id"]
    home.mkdir(mode=0o700, parents=True, exist_ok=True)
    with (home / "run.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise ValueError("fetcher already running") from None
        binding = home / "identity.json"
        if binding.exists():
            if json.loads(binding.read_text(encoding="utf8")) != owner:
                raise ValueError("fetcher_id already bound to a different source or keyword")
        else:
            if (home / "state.json").exists():
                raise ValueError("unbound fetcher state")
            binding.write_text(canonical_json(owner), encoding="utf8")
        yield home


@contextmanager
def request_slot(gate, directory, delay, sleep):
    """Serialize a single request through classification of upstream rejections."""
    gate.mkdir(mode=0o700, exist_ok=True)
    with (gate / "request.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        pause = gate / "pause"
        if pause.exists():
            yield None
            return
        # Waiting under the lock also spaces requests across process restarts.
        sleep(delay)
        # A crash leaves the marker for operator review. Never unlink the lock.
        with pause.open("x", encoding="utf8") as marker:
            marker.write(f"{directory.parent.name}/{directory.name}\n")
        yield pause
