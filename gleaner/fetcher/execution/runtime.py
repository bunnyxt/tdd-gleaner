"""Local POSIX coordination for independently scheduled discovery processes."""

import fcntl
import json
from contextlib import contextmanager

from ...util import canonical_json


class AlreadyRunning(ValueError):
    pass


@contextmanager
def instance_lock(home):
    home.mkdir(mode=0o700, parents=True, exist_ok=True)
    with (home / "run.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise AlreadyRunning("fetcher already running") from None
        yield


@contextmanager
def runtime(root, owner):
    home = root / owner["fetcher_id"]
    with instance_lock(home):
        binding = home / "identity.json"
        if binding.exists():
            if json.loads(binding.read_text(encoding="utf8")) != owner:
                raise ValueError("fetcher_id already bound to a different template")
        else:
            if (home / "state.sqlite").exists():
                raise ValueError("unbound fetcher state")
            binding.write_text(canonical_json(owner), encoding="utf8")
        yield home
